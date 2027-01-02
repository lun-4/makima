use super::async_task::{
    DeferQueue, DeferredCallback, PendingAsyncTask, SpawnQueue, TaskCall, spawn_async_task,
    until_abandoned,
};
use super::commands::{
    CommandArgumentContext, CommandArgumentLifecycle, CommandArgumentLifecycleRequest,
    LUA_COMMAND_ATTACHMENTS, LuaCommandBehavior, LuaCommandCompletion, command_registrations,
    lifecycle_superseded, resolve_command_handler,
};
use super::gate::{
    GateGuard, InflightGate, MutationGuard, covered, drain_mutations, retain_nested_slot,
    validate_fs_mutation,
};
use super::hooks::run_pre_tool_call_hook;
use super::plugins::{PluginMap, PluginOwner};
use super::request::{Request, reply_to};
use super::restore::RestoreReply;
use super::task::{
    CommandTaskInvocation, DelegatedTool, KillReason, SPAWN_QUEUE_NOT_INIT, TaskCell, TaskHandle,
    TaskScope, active_task, active_task_id, current_managed_turn, dispatch_host_autocmd,
    enqueue_async_task, job_task_id, lock_cell, register_cancel_hook, register_defer_close,
    with_jobs, with_task_bufs,
};
use super::test_util::{Watchdog, reply_from_lua, store_interrupt};
use super::tool_call::{compute_mutable_path, dispatch_async, run_tool_call};
use super::watchdog::INTERRUPT_CANCELLED_MSG;
use super::worker::{LuaThread, SpawnConfig, spawn, splash_frame};
use super::*;
use crate::UiAction;
use crate::agent_errors::AgentApiError;
use crate::api::autocmd::{AutocmdEntry, AutocmdStore, next_autocmd_id};
#[cfg(unix)]
use crate::api::r#fn::JobCommand;
use crate::api::r#fn::{JobCallbacks, JobOwner, JobSpawn};
use crate::api::tool::{ToolCallReply, ToolKeys};
use crate::api::ui::buf::{BufHandle, BufferStore, click_fn};
use crate::api::ui::label::{MessageLabel, MessageLabelAgent, MessageLabelContext};
use crate::api::util::command::CommandHandlerMap;
use crate::api::util::ctx::LuaCtx;
use crate::bundle::Bundle;
use crate::coalesced_latest::CoalescedLatest;
use crate::orchestration::TrustedTarget;
use crate::plugin_permissions::PluginPermissions;
use crate::splash::SplashPull;
#[cfg(unix)]
use crate::test_support::poll_until;
use crate::test_support::{HANG_GUARD, block_on_bounded};
use flume::Sender;
use futures::future::LocalBoxFuture;
use futures_lite::future::{pending, poll_once};
use include_dir::Dir;
use luau_host::{
    INTERRUPT_DEADLINE_MSG, INTERRUPT_SHUTDOWN_MSG, KILL_GRACE, WATCHDOG_POLL_INTERVAL,
    install_compiler, watchdog_interrupt,
};
use makima_agent::cancel::{CancelToken, CancelTrigger};
use makima_agent::tools::hook::{HOOK_FAILED_REJECTION, PreToolVerdict};
use makima_agent::tools::test_support::stub_ctx;
use makima_agent::tools::{Deadline, ToolRegistry};
use makima_agent::{
    AgentId, AgentManagerHandle, AgentMode, CallFeed, CallOrigin, CallScope, EventSender,
    SharedBuf, SnapshotLine, SnapshotSpan, SpanStyle, ToolDoneEvent,
};
use makima_commands::{
    CommandArguments, CommandBehavior, CommandCompletion, CommandDocs, CommandError, CommandFuture,
    CommandInvocation, CommandOutcome, CommandRegistry, CommandSpec, CompletionContext,
    CompletionError, CompletionItem, ProducerPrecedence, Registration, TargetCapabilities,
};
use makima_config::Shell;
use makima_domain::{LockExt, ModelId, ModelSelection, ModelSettings};
use makima_providers::ModelReport;
use mlua::{FromLua, Function, Lua, MultiValue, RegistryKey, Table, Value as LuaValue, WeakLua};
#[cfg(unix)]
use rustix::process::{Pid, test_kill_process_group};
use serde_json::Value;
use std::cell::RefCell;
use std::collections::HashMap;
use std::future::poll_fn;
use std::path::{Path, PathBuf};
use std::pin::pin;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::thread;
use std::time::{Duration, Instant};
use test_case::test_case;

static EMPTY_BUNDLE: Dir<'static> = Dir::new("", &[]);
const LINKED_AGENT: &str = "agent-linked";

/// A call the bridge sent because the agent had a hook is rejected, and
/// its tool never runs, when the hook was cleared before the runtime
/// got to it.
#[test]
fn queued_pre_tool_call_rejects_after_hook_is_cleared() {
    let lua = Lua::new();
    lua.set_app_data(crate::hook::AgentHooks::default());
    let gate = Rc::new(InflightGate::new(lua.clone()));
    let ctx = makima_agent::tools::test_support::stub_ctx(&makima_agent::AgentMode::Build);
    let verdict = smol::block_on(run_pre_tool_call_hook(
        &lua,
        &gate,
        PreToolHookRun {
            agent_id: AgentId::generate(),
            deadline: Instant::now() + Duration::from_secs(1),
            call: serde_json::json!({ "tool": "write", "tool_id": "t1", "input": {}, "origin": "model" }),
            ctx: Box::new(LuaCtx::handler(&ctx)),
        },
    ));
    assert!(
        matches!(&verdict, PreToolVerdict::Reject(reason) if reason == HOOK_FAILED_REJECTION),
        "{verdict:?}"
    );
}

#[test]
fn nested_slot_keeps_reload_waiting_after_parent_exits() {
    let gate = Rc::new(InflightGate::new(Lua::new()));
    let parent = GateGuard::new(&gate);
    let child = retain_nested_slot(&gate, true).unwrap();
    drop(parent);
    smol::block_on(async {
        let mut drained = Box::pin(gate.drain());
        assert!(poll_once(drained.as_mut()).await.is_none());
        drop(child);
        drained.await;
    });
    assert_eq!(gate.count.get(), 0);
}

#[test]
fn worker_mutation_keeps_its_invoking_tool_pending() {
    let lua = Lua::new();
    let parent = TaskCell::new(CancelToken::none(), None, None).into_handle();
    let mut worker = TaskCell::new(CancelToken::none(), None, None);
    worker.mutation_owner = Some(Arc::clone(&parent));
    let scope = TaskScope::new(&lua, worker);
    smol::block_on(async {
        let guard = scope
            .scope_future(async { MutationGuard::capture().unwrap() })
            .await;
        assert_eq!(lock_cell(&parent).pending_mutations, 1);
        assert_eq!(lock_cell(scope.handle()).pending_mutations, 1);
        let mut draining = Box::pin(drain_mutations(&parent));
        assert!(poll_once(draining.as_mut()).await.is_none());
        drop(guard);
        draining.await;
        assert_eq!(lock_cell(&parent).pending_mutations, 0);
        assert_eq!(lock_cell(scope.handle()).pending_mutations, 0);
    });
}

#[test_case(false; "trusted_background_persists")]
#[test_case(true; "delegated_background_stays_sealed")]
fn worker_mutation_admission_after_parent_exit(delegated: bool) {
    let lua = enqueue_test_lua();
    let parent = TaskScope::detached(&lua);
    if delegated {
        lock_cell(parent.handle()).delegated_tool = Some(DelegatedTool { session: None });
    }
    let (completed, result) = flume::bounded(1);
    let worker = lua
        .create_function(move |lua, ()| {
            completed.send(validate_fs_mutation(lua)).unwrap();
            Ok(())
        })
        .unwrap();
    enqueue_async_task(&lua, lua.create_registry_value(worker).unwrap()).unwrap();
    let task = lua.app_data_ref::<SpawnQueue>().unwrap().rx.recv().unwrap();
    let handle = Arc::clone(parent.handle());
    smol::block_on(drain_mutations(&handle));
    drop(parent);
    let ex = Rc::new(smol::LocalExecutor::new());
    let gate = Rc::new(InflightGate::new(lua.clone()));
    let callbacks = Rc::new(InflightGate::new(lua.clone()));
    smol::block_on(ex.run(async {
        spawn_async_task(&lua, &ex, &gate, &callbacks, task);
        assert_eq!(
            result.recv_async().await.unwrap(),
            if delegated {
                Err(AgentApiError::InvocationExpired.into())
            } else {
                Ok(())
            }
        );
        gate.drain().await;
    }));
}

#[test]
fn presentation_worker_keeps_caller_cancellation_after_handler_retirement() {
    let lua = enqueue_test_lua();
    let (caller, cancel) = CancelToken::new();
    let (handler_trigger, handler_cancel) = cancel.child();
    let mut cell = TaskCell::new(handler_cancel, None, None);
    cell.worker_cancel = Some(cancel);
    cell.delegated_tool = Some(DelegatedTool { session: None });
    let parent = TaskScope::new(&lua, cell);
    enqueue_async_task(&lua, enqueue_dummy(&lua)).unwrap();
    let task = lua.app_data_ref::<SpawnQueue>().unwrap().rx.recv().unwrap();
    drop(handler_trigger);
    assert!(!task.cancel.is_cancelled());
    drop(parent);
    caller.cancel();
    assert!(task.cancel.is_cancelled());
}

/// The end of a call cancels it, and can come before the coloring of its body
/// has begun. A call that is stopped leaves nothing to color.
#[test_case(true ; "finished")]
#[test_case(false ; "stopped")]
fn queued_work_of_a_finished_call_still_runs(finished: bool) {
    const CALL: &str = "call";
    let lua = enqueue_test_lua();
    let (_trigger, cancel) = CancelToken::new();
    let call = CallScope::stub(
        CALL,
        CALL,
        CallOrigin::Model,
        &EventSender::unheard(),
        &cancel,
    );
    let live = Some(Arc::clone(call.feed()));
    let parent = TaskScope::new(&lua, TaskCell::new(call.cancel().clone(), None, live));
    let ran = Arc::new(AtomicBool::new(false));
    let runs = Arc::clone(&ran);
    let work = lua
        .create_function(move |_, ()| {
            runs.store(true, Ordering::Release);
            Ok(())
        })
        .unwrap();
    enqueue_async_task(&lua, lua.create_registry_value(work).unwrap()).unwrap();
    let task = lua.app_data_ref::<SpawnQueue>().unwrap().rx.recv().unwrap();
    drop(parent);
    if finished {
        call.settle(ToolDoneEvent::error(CALL, CALL));
    }
    call.end();
    assert!(task.cancel.is_cancelled());

    let ex = Rc::new(smol::LocalExecutor::new());
    let gate = Rc::new(InflightGate::new(lua.clone()));
    let callbacks = Rc::new(InflightGate::new(lua.clone()));
    smol::block_on(ex.run(async {
        spawn_async_task(&lua, &ex, &gate, &callbacks, task);
        while !ex.is_empty() {
            smol::future::yield_now().await;
        }
    }));
    assert_eq!(ran.load(Ordering::Acquire), finished);
}

#[test]
fn queued_worker_cannot_mutate_after_parent_settlement() {
    let lua = enqueue_test_lua();
    let parent = TaskScope::detached(&lua);
    lock_cell(parent.handle()).delegated_tool = Some(DelegatedTool { session: None });
    let worker = lua
        .create_function(|lua, ()| {
            assert_eq!(
                validate_fs_mutation(lua),
                Err(AgentApiError::InvocationExpired.into())
            );
            assert_eq!(
                MutationGuard::capture().err(),
                Some(AgentApiError::InvocationExpired.message().into())
            );
            Ok(())
        })
        .unwrap();
    enqueue_async_task(&lua, lua.create_registry_value(worker).unwrap()).unwrap();
    let task = lua.app_data_ref::<SpawnQueue>().unwrap().rx.recv().unwrap();
    let ex = Rc::new(smol::LocalExecutor::new());
    let gate = Rc::new(InflightGate::new(lua.clone()));
    let callbacks = Rc::new(InflightGate::new(lua.clone()));
    smol::block_on(ex.run(async {
        drain_mutations(parent.handle()).await;
        spawn_async_task(&lua, &ex, &gate, &callbacks, task);
        gate.drain().await;
        assert_eq!(lock_cell(parent.handle()).pending_mutations, 0);
    }));
}

#[test]
fn parked_read_worker_rejects_write_after_parent_returns() {
    const BEFORE: &str = "original";
    const AFTER: &str = "late mutation";
    let lua = enqueue_test_lua();
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("worker.txt");
    std::fs::write(&path, BEFORE).unwrap();
    lua.set_app_data(crate::api::fs::FsBackendHandle(Arc::new(
        crate::api::fs::RealFs,
    )));
    let fs = crate::api::fs::create_fs_table(&lua, &PluginPermissions::trusted()).unwrap();
    let read: Function = fs.get("read").unwrap();
    let (entered, started) = flume::bounded(1);
    let (release, parked) = flume::bounded::<()>(1);
    fs.set(
        "read",
        lua.create_async_function(move |_, path: String| {
            let read = read.clone();
            let entered = entered.clone();
            let parked = parked.clone();
            async move {
                entered.send(()).unwrap();
                parked.recv_async().await.unwrap();
                read.call_async::<MultiValue>(path).await
            }
        })
        .unwrap(),
    )
    .unwrap();
    lua.globals().set("fs", fs).unwrap();
    lua.globals().set("path", path.to_str().unwrap()).unwrap();
    lua.globals().set("after", AFTER).unwrap();
    let (finished, results) = flume::bounded(1);
    lua.globals()
        .set(
            "finished",
            lua.create_function(move |_, result: (Option<bool>, Option<String>, String)| {
                finished.send(result).unwrap();
                Ok(())
            })
            .unwrap(),
        )
        .unwrap();
    let parent = TaskScope::detached(&lua);
    lock_cell(parent.handle()).delegated_tool = Some(DelegatedTool { session: None });
    let worker: Function = lua
        .load(
            r#"
            return function()
                local content = assert(fs.read(path))
                local ok, err = fs.write(path, after)
                finished(ok, err, content)
            end
        "#,
        )
        .eval()
        .unwrap();
    enqueue_async_task(&lua, lua.create_registry_value(worker).unwrap()).unwrap();
    let task = lua.app_data_ref::<SpawnQueue>().unwrap().rx.recv().unwrap();
    let ex = Rc::new(smol::LocalExecutor::new());
    let gate = Rc::new(InflightGate::new(lua.clone()));
    let callbacks = Rc::new(InflightGate::new(lua.clone()));
    smol::block_on(ex.run(async {
        spawn_async_task(&lua, &ex, &gate, &callbacks, task);
        started.recv_async().await.unwrap();
        drain_mutations(parent.handle()).await;
        release.send(()).unwrap();
        let (ok, error, content) = results.recv_async().await.unwrap();
        assert_eq!(ok, None);
        assert_eq!(
            error.as_deref(),
            Some(AgentApiError::InvocationExpired.message())
        );
        assert_eq!(content, BEFORE);
        gate.drain().await;
    }));
    assert_eq!(std::fs::read_to_string(&path).unwrap(), BEFORE);
}

fn empty_runtime(registry: Arc<ToolRegistry>, state_dir: &Path) -> LuaThread {
    spawn(
        registry,
        SpawnConfig {
            command_registry: CommandRegistry::new(),
            modes: Arc::new(makima_agent::ModeRegistry::builtin()),
            session_options: Default::default(),
            bundle: Bundle::new(&EMPTY_BUNDLE),
            jit: false,
            plugin_rules: Arc::default(),
            state_dir: Some(state_dir.to_path_buf()),
            fs: Arc::new(crate::api::fs::InMemoryFs::new()),
            session_provider_preparer: None,
            orchestration_services: Default::default(),
        },
    )
    .unwrap()
}

fn load_plugin(runtime: &LuaThread, name: &str, source: String) {
    let (reply, loaded) = flume::bounded(1);
    let request = Request::LoadSource {
        name: Arc::from(name),
        source,
        plugin_dir: None,
        permissions: PluginPermissions::trusted(),
        opts: Default::default(),
        reply,
    };
    runtime.lanes.tx.send(request).unwrap();
    loaded.recv().unwrap().unwrap();
}

/// Runs {call} as a provider call nobody cancels, like an auth check, and
/// stops the runtime once {call} has sent a value and is pending. Returns that
/// value and a handle that tells whether the VM is gone.
fn shut_down_under_a_pending_call<T: Send + 'static>(
    source: &str,
    call: impl FnOnce(Lua, Sender<T>) -> LocalBoxFuture<'static, ()> + Send + 'static,
) -> (T, WeakLua) {
    let directory = tempfile::tempdir().unwrap();
    let mut runtime = empty_runtime(Arc::new(ToolRegistry::new()), directory.path());
    load_plugin(&runtime, "pending_call", source.to_owned());
    let (vm, vm_rx) = flume::bounded(1);
    let (ready, ready_rx) = flume::bounded(1);
    runtime
        .lanes
        .tx
        .send(Request::Provider {
            cancel: CancelToken::none(),
            job: Box::new(move |lua| {
                vm.send(lua.weak()).unwrap();
                Box::pin(async move {
                    call(lua, ready).await;
                    pending::<()>().await;
                })
            }),
        })
        .unwrap();
    let sent = ready_rx.recv_timeout(HANG_GUARD).unwrap();
    runtime.shutdown.store(true, Ordering::Release);
    runtime.lanes.prio_tx.send(Request::Shutdown).unwrap();
    runtime.join.take().unwrap().join().unwrap();
    (sent, vm_rx.recv().unwrap())
}

/// The global here keeps the VM for good, so its jobs never drop with it.
#[cfg(unix)]
#[test]
fn shutdown_kills_processes_even_when_the_vm_stays() {
    let (pid, vm) = shut_down_under_a_pending_call("", |lua, ready| {
        Box::pin(async move {
            let held = lua.clone();
            let hold = lua.create_function(move |_, ()| Ok(held.used_memory()));
            lua.globals().raw_set("hold", hold.unwrap()).unwrap();
            let owner = JobOwner::Plugin(Arc::from("provider"));
            let command = JobCommand::Argv(vec!["sleep".into(), "600".into()]);
            let (spawn, callbacks) = (JobSpawn::default(), JobCallbacks::default());
            let started = with_jobs(&lua, |store| {
                store.start(owner, command, spawn, callbacks, Shell::Auto)
            });
            ready.send(started.unwrap().pid).unwrap();
        })
    });
    let group = Pid::from_raw(pid.cast_signed()).unwrap();
    poll_until("the end of the process", || {
        test_kill_process_group(group).is_err().then_some(())
    });
    assert!(vm.try_upgrade().is_some());
}

/// The watchdog's interrupt stops the coroutine before it can drop its future,
/// which holds the VM, so both stay as garbage for the last collection.
#[test]
fn shutdown_frees_a_vm_whose_parked_coroutine_was_interrupted() {
    let ((), vm) = shut_down_under_a_pending_call("", |lua, ready| {
        Box::pin(async move {
            let park = lua
                .create_async_function(|lua, ()| async move {
                    pending::<()>().await;
                    Ok(lua.used_memory())
                })
                .unwrap();
            let arm_interrupt = async {
                lua.exec_raw_lua(|raw| store_interrupt(raw.state(), Some(watchdog_interrupt)));
                ready.send(()).unwrap();
                pending().await
            };
            let _ = futures_lite::future::or(park.call_async::<usize>(()), arm_interrupt).await;
        })
    });
    assert!(vm.try_upgrade().is_none());
}

#[test]
fn a_kept_slot_continuation_does_not_hold_the_vm() {
    const SOURCE: &str = r#"
        makima.api.declare_slot("kept", function() end)
        makima.api.set_slot("kept", function(prev) kept = prev end)
    "#;
    let ((), vm) = shut_down_under_a_pending_call(SOURCE, |lua, ready| {
        Box::pin(async move {
            crate::api::slot::invoke_slot_from_host(&lua, "kept", MultiValue::new())
                .await
                .unwrap();
            ready.send(()).unwrap();
        })
    });
    assert!(vm.try_upgrade().is_none());
}

#[test]
fn host_shutdown_waits_for_started_blocking_mutation() {
    const PLUGIN: &str = "shutdown_mutation";
    const BEFORE: &str = "before shutdown";
    const AFTER: &str = "settled write";
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("target.txt");
    std::fs::write(&path, BEFORE).unwrap();
    let registry = Arc::new(ToolRegistry::new());
    let mut runtime = empty_runtime(registry.clone(), directory.path());
    let (entered, started) = flume::bounded(1);
    let (release, parked) = flume::bounded::<()>(1);
    let active = Arc::new(Mutex::new(None::<TaskHandle>));
    let handler_active = Arc::clone(&active);
    let (installed, ready) = flume::bounded(1);
    let destination = path.clone();
    runtime
        .lanes
        .tx
        .send(Request::Provider {
            cancel: CancelToken::none(),
            job: Box::new(move |lua| {
                Box::pin(async move {
                    let mutation = lua
                        .create_async_function(move |lua, ()| {
                            *handler_active.lock().unwrap() =
                                Some(lua.app_data_ref::<TaskHandle>().unwrap().clone());
                            let entered = entered.clone();
                            let parked = parked.clone();
                            let destination = destination.clone();
                            async move {
                                crate::api::fs::mutate_for_test(move || {
                                    entered.send(()).unwrap();
                                    parked.recv().unwrap();
                                    std::fs::write(destination, AFTER)
                                })
                                .await
                                .map_err(mlua::Error::external)
                            }
                        })
                        .unwrap();
                    lua.globals().set("test_mutation", mutation).unwrap();
                    installed.send(()).unwrap();
                })
            }),
        })
        .unwrap();
    ready.recv().unwrap();
    load_plugin(
        &runtime,
        PLUGIN,
        format!(
            r#"
                makima.api.register_tool({{
                    name = "{PLUGIN}", description = "shutdown settlement", schema = {{ type = "object", properties = {{}} }},
                    handler = function() test_mutation(); return "finished" end,
                }})
            "#
        ),
    );
    let tool = registry.get(PLUGIN).unwrap();
    let invocation = tool.tool.parse(&Value::Object(Default::default())).unwrap();
    let ctx = makima_agent::tools::test_support::stub_ctx(&makima_agent::AgentMode::Build);
    let (joined, exited) = flume::bounded(1);
    let join = runtime.join.take().unwrap();
    let observer = thread::spawn(move || {
        join.join().unwrap();
        joined.send(()).unwrap();
    });
    smol::block_on(async {
        let mut running = invocation.execute(&ctx);
        assert!(poll_once(running.as_mut()).await.is_none());
        futures_lite::future::or(
            async {
                running.as_mut().await;
                panic!("handler returned before blocking mutation started");
            },
            async { started.recv_async().await.unwrap() },
        )
        .await;
        let handle = active.lock().unwrap().clone().unwrap();
        runtime.shutdown.store(true, Ordering::Release);
        runtime.lanes.prio_tx.send(Request::Shutdown).unwrap();
        futures_lite::future::or(
            async {
                running.as_mut().await;
                panic!("shutdown returned before mutation settlement");
            },
            async {
                while lock_cell(&handle).mutations_open {
                    smol::future::yield_now().await;
                }
            },
        )
        .await;
        assert!(poll_once(running.as_mut()).await.is_none());
        assert_eq!(exited.try_recv(), Err(flume::TryRecvError::Empty));
        assert_eq!(std::fs::read_to_string(&path).unwrap(), BEFORE);
        release.send(()).unwrap();
        assert!(running.await.output.is_err());
        exited.recv_async().await.unwrap();
        assert_eq!(std::fs::read_to_string(&path).unwrap(), AFTER);
    });
    observer.join().unwrap();
}

#[test_case(false; "cancelled")]
#[test_case(true; "deadline")]
fn tool_reply_waits_for_abandoned_blocking_mutation(deadline: bool) {
    const PLUGIN: &str = "settle_mutation";
    const GENERATION: u64 = 1;
    const BEFORE: &str = "before";
    const AFTER: &str = "after";
    let lua = Lua::new();
    let dir = tempfile::TempDir::new().unwrap();
    let path = dir.path().join(PLUGIN);
    std::fs::write(&path, BEFORE).unwrap();
    let (entered, started) = flume::bounded(1);
    let (release, parked) = flume::bounded::<()>(1);
    let active = Arc::new(Mutex::new(None::<TaskHandle>));
    let handler_active = Arc::clone(&active);
    let mutation_path = path.clone();
    let handler = lua
        .create_async_function(move |lua, _: MultiValue| {
            *handler_active.lock().unwrap() =
                Some(lua.app_data_ref::<TaskHandle>().unwrap().clone());
            let entered = entered.clone();
            let parked = parked.clone();
            let path = mutation_path.clone();
            async move {
                crate::api::fs::mutate_for_test(move || {
                    entered.send(()).unwrap();
                    parked.recv().unwrap();
                    std::fs::write(path, AFTER)
                })
                .await
                .map_err(mlua::Error::external)?;
                Ok(LuaValue::Nil)
            }
        })
        .unwrap();
    let plugins: PluginMap = Rc::new(RefCell::new(HashMap::from([(
        Arc::from(PLUGIN),
        PluginOwner {
            generation: GENERATION,
            tools: HashMap::from([(
                Arc::from(PLUGIN),
                ToolKeys {
                    handler: lua.create_registry_value(handler).unwrap(),
                    header: None,
                    restore: None,
                    start: None,
                    permission_scopes: None,
                    mutable_path: None,
                    describe: None,
                    lifecycle: None,
                },
            )]),
            permissions: PluginPermissions::trusted(),
        },
    )])));
    crate::orchestration::install_plugin_authority(&lua, Arc::from(PLUGIN));
    let gate = Rc::new(InflightGate::new(lua.clone()));
    let (trigger, cancel) = CancelToken::new();
    let mut ctx = makima_agent::tools::test_support::stub_ctx(&makima_agent::AgentMode::Build);
    ctx.cancel = cancel;
    smol::block_on(async {
        let mut running = Box::pin(covered(
            Some(GateGuard::new(&gate)),
            run_tool_call(
                lua.clone(),
                Arc::from(PLUGIN),
                Arc::from(PLUGIN),
                GENERATION,
                Value::Null,
                Box::new(LuaCtx::handler(&ctx)),
                ctx.cancel.clone(),
                None,
                Rc::default(),
                Rc::default(),
                plugins,
                Arc::new(AtomicBool::new(false)),
            ),
        ));
        assert!(poll_once(running.as_mut()).await.is_none());
        futures_lite::future::or(
            async {
                running.as_mut().await;
                panic!("handler returned before blocking mutation started");
            },
            async { started.recv_async().await.unwrap() },
        )
        .await;
        let handle = active.lock().unwrap().clone().unwrap();
        if deadline {
            let cell = lock_cell(&handle);
            cell.deadline.replace(Deadline::at(Instant::now()));
            cell.deadline_changed.notify(usize::MAX);
        } else {
            trigger.cancel();
        }
        futures_lite::future::or(
            async {
                running.as_mut().await;
                panic!("reply preceded mutation settlement");
            },
            async {
                while lock_cell(&handle).mutations_open {
                    smol::future::yield_now().await;
                }
            },
        )
        .await;
        assert!(poll_once(running.as_mut()).await.is_none());
        assert_eq!(lock_cell(&handle).pending_mutations, 1);
        assert_eq!(gate.count.get(), 1);
        assert_eq!(std::fs::read_to_string(&path).unwrap(), BEFORE);
        release.send(()).unwrap();
        let reply = running.await;
        assert!(reply.result.is_err());
        assert_eq!(std::fs::read_to_string(&path).unwrap(), AFTER);
        assert_eq!(lock_cell(&handle).pending_mutations, 0);
        assert_eq!(gate.count.get(), 0);
    });
}

#[test]
fn parked_mutable_path_deadline_stops_the_live_callback() {
    const PLUGIN: &str = "deadline_mutable";
    const GENERATION: u64 = 1;
    const DEADLINE_BUDGET: Duration = Duration::from_secs(60);
    let lua = Lua::new();
    let resumed = Arc::new(AtomicBool::new(false));
    let (entered, started) = flume::bounded(1);
    let (release, parked) = flume::bounded::<()>(1);
    let callback_resumed = Arc::clone(&resumed);
    let callback = lua
        .create_async_function(move |_, _: MultiValue| {
            let entered = entered.clone();
            let parked = parked.clone();
            let resumed = callback_resumed.clone();
            async move {
                entered.send(()).unwrap();
                parked.recv_async().await.unwrap();
                resumed.store(true, Ordering::SeqCst);
                Ok(LuaValue::Nil)
            }
        })
        .unwrap();
    let handler = lua.create_function(|_, ()| Ok(())).unwrap();
    let plugins: PluginMap = Rc::new(RefCell::new(HashMap::from([(
        Arc::from(PLUGIN),
        PluginOwner {
            generation: GENERATION,
            tools: HashMap::from([(
                Arc::from(PLUGIN),
                ToolKeys {
                    handler: lua.create_registry_value(handler).unwrap(),
                    header: None,
                    restore: None,
                    start: None,
                    permission_scopes: None,
                    mutable_path: Some(lua.create_registry_value(callback).unwrap()),
                    describe: None,
                    lifecycle: None,
                },
            )]),
            permissions: PluginPermissions::trusted(),
        },
    )])));
    crate::orchestration::install_plugin_authority(&lua, Arc::from(PLUGIN));
    let gate = Rc::new(InflightGate::new(lua.clone()));
    let (expired, deadline) = flume::bounded::<()>(1);
    let plugin = Arc::from(PLUGIN);
    smol::block_on(async {
        let mut running = Box::pin(compute_mutable_path(
            &lua,
            &plugins,
            &gate,
            &plugin,
            PLUGIN,
            GENERATION,
            Value::Null,
            PathBuf::new(),
            None,
            CancelToken::none(),
            Instant::now() + DEADLINE_BUDGET,
            async {
                deadline.recv_async().await.unwrap();
            },
        ));
        assert!(poll_once(running.as_mut()).await.is_none());
        started.recv_async().await.unwrap();
        assert_eq!(gate.count.get(), 1);
        expired.send(()).unwrap();
        assert!(running.await.unwrap_err().contains(HANDLER_TIMEOUT_MSG));
        assert_eq!(gate.count.get(), 0);
        release.send(()).unwrap();
        assert!(!resumed.load(Ordering::SeqCst));
    });
}

#[test_case(false; "normal_exit")]
#[test_case(true; "cancelled_exit")]
fn scope_cleanup_expires_retained_handle(cancelled: bool) {
    let lua = Lua::new();
    assert!(current_managed_turn(&lua).is_none());
    let (trigger, cancel) = CancelToken::new();
    let scope = TaskScope::new(&lua, TaskCell::new(cancel, None, None));
    let retained = Arc::clone(scope.handle());
    let cleaned = Arc::new(AtomicU64::new(0));
    for index in 1..=2 {
        let cleaned = cleaned.clone();
        register_defer_close(
            &lua,
            Box::new(move || {
                cleaned
                    .try_update(Ordering::SeqCst, Ordering::SeqCst, |value| {
                        Some(value * 10 + index)
                    })
                    .unwrap();
            }),
        )
        .unwrap();
    }
    let cleanup_handle = retained.clone();
    register_defer_close(
        &lua,
        Box::new(move || {
            assert!(!lock_cell(&cleanup_handle).scope_alive);
        }),
    )
    .unwrap();
    if cancelled {
        drop(trigger);
    }
    drop(scope);
    assert_eq!(cleaned.load(Ordering::SeqCst), 21);
    assert!(!lock_cell(&retained).scope_alive);
    assert!(register_defer_close(&lua, Box::new(|| {})).is_err());
}

#[test]
fn concurrent_scope_drop_cleans_parked_future_without_resume() {
    smol::block_on(async {
        let lua = Lua::new();
        let first = TaskScope::detached(&lua);
        let first_id = lock_cell(first.handle()).id;
        let second = TaskScope::detached(&lua);
        let second_id = lock_cell(second.handle()).id;
        let cleaned = Arc::new(AtomicBool::new(false));
        let cleanup = cleaned.clone();
        let mut work = Box::pin(first.scope_future(async {
            assert_eq!(active_task_id(&lua), Some(first_id));
            register_defer_close(
                &lua,
                Box::new(move || cleanup.store(true, Ordering::Release)),
            )
            .unwrap();
            std::future::pending::<()>().await;
        }));
        assert!(poll_once(&mut work).await.is_none());
        second
            .scope_future(async {
                assert_eq!(active_task_id(&lua), Some(second_id));
            })
            .await;
        drop(work);
        drop(first);
        assert!(cleaned.load(Ordering::Acquire));
        drop(second);
    });
}

struct FakeCommandHost;

#[derive(Default)]
struct CompletionContextProbe(Mutex<Vec<CompletionContext>>);

impl CommandCompletion for CompletionContextProbe {
    fn complete(
        &self,
        context: CompletionContext,
        _cancellation: makima_commands::CancellationToken,
    ) -> CommandFuture<Result<Vec<CompletionItem>, CompletionError>> {
        self.0.lock_unpoisoned().push(context);
        Box::pin(async { Ok(Vec::new()) })
    }
}

impl makima_commands::CommandHost for FakeCommandHost {
    fn request(
        &self,
        _request: makima_commands::HostRequest,
    ) -> CommandFuture<Result<makima_commands::HostResponse, CommandError>> {
        Box::pin(async { Ok(makima_commands::HostResponse::Completed) })
    }
}

fn make_buf_handle(text: &str) -> BufHandle {
    let buf = Arc::new(makima_agent::SharedBuf::new());
    buf.append(SnapshotLine {
        spans: vec![SnapshotSpan {
            text: text.into(),
            style: SpanStyle::Default,
        }],
    });
    BufHandle { buf }
}

fn test_lua() -> Lua {
    let lua = Lua::new();
    lua.set_app_data(BufferStore::new());
    lua
}

fn lifecycle_req(event: CommandArgumentLifecycle) -> CommandArgumentLifecycleRequest {
    CommandArgumentLifecycleRequest {
        context: CommandArgumentContext {
            command: Arc::from("/cmd"),
            plugin: Arc::from("plugin"),
            args: String::new(),
            arg: String::new(),
            index: 0,
            mode: "build".into(),
            session: 1,
            generation: 1,
            command_generation: 0,
            argument_name: None,
            argument_kind: None,
            preceding_arguments: Arc::from([]),
        },
        callbacks: None,
        event,
        item: None,
        cancel: CancelToken::none(),
        _lifecycle_owner: None,
    }
}

#[test_case(CommandArgumentLifecycle::Highlight, CommandArgumentLifecycle::Highlight, true  ; "highlight_coalesces_highlight")]
#[test_case(CommandArgumentLifecycle::Accept,  CommandArgumentLifecycle::Highlight, false ; "late_highlight_keeps_accept")]
#[test_case(CommandArgumentLifecycle::Cancel,  CommandArgumentLifecycle::Highlight, false ; "late_highlight_keeps_cancel")]
#[test_case(CommandArgumentLifecycle::Highlight, CommandArgumentLifecycle::Accept,  true  ; "accept_supersedes_highlight")]
#[test_case(CommandArgumentLifecycle::Highlight, CommandArgumentLifecycle::Cancel,  true  ; "cancel_supersedes_highlight")]
#[test_case(CommandArgumentLifecycle::Accept,  CommandArgumentLifecycle::Accept,  false ; "accepts_both_run")]
#[test_case(CommandArgumentLifecycle::Accept,  CommandArgumentLifecycle::Cancel,  false ; "accept_then_cancel_both_run")]
#[test_case(CommandArgumentLifecycle::Cancel,  CommandArgumentLifecycle::Accept,  false ; "cancel_then_accept_both_run")]
#[test_case(CommandArgumentLifecycle::Cancel,  CommandArgumentLifecycle::Cancel,  true  ; "cancels_coalesce")]
fn lifecycle_superseded_table(
    this_event: CommandArgumentLifecycle,
    pending_event: CommandArgumentLifecycle,
    expected: bool,
) {
    assert_eq!(
        lifecycle_superseded(&lifecycle_req(this_event), &lifecycle_req(pending_event)),
        expected
    );
}

#[test_case(|request: &mut CommandArgumentLifecycleRequest| request.context.index += 1; "argument")]
#[test_case(|request: &mut CommandArgumentLifecycleRequest| request.context.session += 1; "session")]
#[test_case(|request: &mut CommandArgumentLifecycleRequest| request.context.command = Arc::from("/other"); "command")]
#[test_case(|request: &mut CommandArgumentLifecycleRequest| request.context.plugin = Arc::from("other"); "plugin")]
#[test_case(|request: &mut CommandArgumentLifecycleRequest| request.context.command_generation += 1; "command_generation")]
fn lifecycle_events_from_distinct_providers_do_not_coalesce(
    change_identity: fn(&mut CommandArgumentLifecycleRequest),
) {
    let this = lifecycle_req(CommandArgumentLifecycle::Cancel);
    let mut pending = lifecycle_req(CommandArgumentLifecycle::Cancel);
    change_identity(&mut pending);

    assert!(!lifecycle_superseded(&this, &pending));
}

#[test_case(Some(LINKED_AGENT) ; "linked")]
#[test_case(None ; "unlinked")]
fn from_lua_value_table_with_body_and_header(agent: Option<&str>) {
    let lua = test_lua();
    let body_handle = lua.create_userdata(make_buf_handle("body line")).unwrap();
    let hdr_handle = lua.create_userdata(make_buf_handle("hdr line")).unwrap();
    let t = lua.create_table().unwrap();
    t.set("llm_output", "text").unwrap();
    t.set("body", body_handle).unwrap();
    t.set("header", hdr_handle).unwrap();
    t.set("agent", agent).unwrap();
    let reply = reply_from_lua(&lua, &LuaValue::Table(t));
    assert_eq!(reply.result, Ok("text".to_string()));
    let body = reply.live_buf.unwrap().take();
    assert_eq!(body.first_line_text(), "body line");
    assert_eq!(reply.header.unwrap().first_line_text(), "hdr line");
    assert_eq!(reply.agent.as_deref(), agent);
}

#[test]
fn from_lua_value_missing_llm_output_still_extracts_body() {
    let lua = test_lua();
    let t = lua.create_table().unwrap();
    t.set("body", lua.create_userdata(make_buf_handle("x")).unwrap())
        .unwrap();
    let reply = reply_from_lua(&lua, &LuaValue::Table(t));
    assert!(reply.result.is_err());
    assert!(reply.live_buf.is_some());
}

#[test]
fn task_scope_clears_bufs_on_drop() {
    let lua = Lua::new();
    let scope = TaskScope::new(&lua, task_cell(None));
    let handle = Arc::clone(scope.handle());
    lock_cell(&handle).bufs.create_live();
    assert!(lock_cell(&handle).bufs.live_buf().is_some());
    drop(scope);
    assert!(lock_cell(&handle).bufs.live_buf().is_none());
}

/// Tasks overlap, so one that ended can be put back as the running task, and
/// stay that between all later ones.
#[test]
fn an_ended_task_does_not_keep_its_agent() {
    let lua = Lua::new();
    let manager = AgentManagerHandle::new(Default::default()).unwrap();
    let agent = manager.reference(AgentId::generate());
    let mut cell = task_cell(None);
    cell.pinned_target = Some(TrustedTarget {
        target: agent.clone(),
        template: stub_ctx(&AgentMode::Build),
    });
    cell.caller = Some(agent);
    let ended = TaskScope::new(&lua, cell);
    let later = TaskScope::new(&lua, task_cell(None));
    drop(ended);
    drop(later);
    assert!(lua.app_data_ref::<TaskHandle>().is_some());

    let session = manager.downgrade();
    drop(manager);
    assert!(session.upgrade().is_none());
}

#[test]
fn task_scope_clears_only_its_jobs_on_drop() {
    let lua = Lua::new();
    let scope = TaskScope::new(&lua, task_cell(None));
    let task_owner = JobOwner::Task(lock_cell(scope.handle()).id);
    let plugin_owner = JobOwner::Plugin(Arc::from("test-plugin"));
    with_jobs(&lua, |store| {
        store
            .start(
                task_owner.clone(),
                "exit 0",
                JobSpawn::default(),
                JobCallbacks::default(),
                Shell::default(),
            )
            .unwrap();
        store
            .start(
                plugin_owner.clone(),
                "exit 0",
                JobSpawn::default(),
                JobCallbacks::default(),
                Shell::default(),
            )
            .unwrap();
    });

    drop(scope);

    with_jobs(&lua, |store| {
        assert!(store.is_empty(&task_owner));
        assert!(!store.is_empty(&plugin_owner));
        store.kill_owner(&lua, &plugin_owner);
    });
}

#[test]
fn task_scope_drop_clears_click_handlers() {
    let lua = Lua::new();
    let scope = TaskScope::new(&lua, task_cell(None));
    let handle = with_task_bufs(&lua, |store| store.create());
    lua.globals()
        .set("buf", lua.create_userdata(handle.clone()).unwrap())
        .unwrap();
    lua.load(r#"buf:on("click", function() end)"#)
        .exec()
        .unwrap();
    assert!(click_fn(&lua, &handle.buf).is_some());
    drop(scope);
    assert!(click_fn(&lua, &handle.buf).is_none());
}

fn task_cell(live: Option<Arc<CallFeed>>) -> TaskCell {
    TaskCell::new(CancelToken::none(), None, live)
}

#[test]
fn with_live_ctx_follows_task_live_field() {
    let lua = Lua::new();

    let with_live = task_cell(Some(Arc::new(CallFeed::of_ended(
        "tool_abc",
        "tool".into(),
        EventSender::unheard(),
    ))));

    let scope = TaskScope::new(&lua, task_cell(None));
    assert!(with_live_ctx(&lua, |_| ()).is_none());
    drop(scope);

    let _scope = TaskScope::new(&lua, with_live);
    assert_eq!(
        with_live_ctx(&lua, |live| live.call().id.clone()).unwrap(),
        "tool_abc"
    );
}

fn gate() -> InflightGate {
    InflightGate::new(Lua::new())
}

#[test]
fn inflight_gate_drain_requires_all_decrements() {
    let ex = smol::LocalExecutor::new();
    smol::block_on(ex.run(async {
        let g = Rc::new(gate());
        g.increment();
        g.increment();
        let g2 = Rc::clone(&g);
        let waiter = ex.spawn(async move { g2.drain().await });
        smol::future::yield_now().await;
        assert!(!waiter.is_finished());
        g.decrement();
        smol::future::yield_now().await;
        assert!(!waiter.is_finished());
        g.decrement();
        waiter.await;
    }));
}

#[test]
fn inflight_gate_blocks_at_max_capacity() {
    let ex = smol::LocalExecutor::new();
    smol::block_on(ex.run(async {
        let g = Rc::new(gate());
        for _ in 0..MAX_INFLIGHT_TOOLS {
            g.increment();
        }
        let g2 = Rc::clone(&g);
        let waiter = ex.spawn(async move { g2.wait_below(MAX_INFLIGHT_TOOLS).await });
        smol::future::yield_now().await;
        assert!(!waiter.is_finished());
        g.decrement();
        waiter.await;
    }));
}

#[test]
fn acquire_caps_concurrent_holders_even_when_spawned_in_bulk() {
    let ex = smol::LocalExecutor::new();
    smol::block_on(ex.run(async {
        let g = Rc::new(gate());
        let (release_tx, release_rx) = flume::unbounded::<()>();
        let tasks: Vec<_> = (0..MAX_INFLIGHT_TOOLS + 1)
            .map(|_| {
                let g = Rc::clone(&g);
                let release_rx = release_rx.clone();
                ex.spawn(async move {
                    let _guard = g.acquire().await;
                    release_rx.recv_async().await.ok();
                })
            })
            .collect();
        for _ in 0..MAX_INFLIGHT_TOOLS + 2 {
            smol::future::yield_now().await;
        }
        assert_eq!(g.count.get(), MAX_INFLIGHT_TOOLS);
        drop(release_tx);
        for t in tasks {
            t.await;
        }
        assert_eq!(g.count.get(), 0);
    }));
}

#[test]
fn extract_restore_reply_userdata_returns_body_only() {
    let lua = test_lua();
    let handle = make_buf_handle("restored line");
    let ud = lua.create_userdata(handle).unwrap();
    let val = LuaValue::UserData(ud);
    let reply = RestoreReply::from_lua(val, &lua).expect("should extract from userdata");
    assert_eq!(reply.body.unwrap().first_line_text(), "restored line");
    assert!(reply.header.is_none());
}

#[test_case(Some(LINKED_AGENT) ; "linked")]
#[test_case(None ; "unlinked")]
fn extract_restore_reply_table_with_body_and_header(agent: Option<&str>) {
    let lua = test_lua();
    let body = lua.create_userdata(make_buf_handle("body")).unwrap();
    let header = lua.create_userdata(make_buf_handle("header")).unwrap();
    let t = lua.create_table().unwrap();
    t.set("body", body).unwrap();
    t.set("header", header).unwrap();
    t.set("agent", agent).unwrap();
    let val = LuaValue::Table(t);
    let reply = RestoreReply::from_lua(val, &lua).unwrap();
    assert_eq!(reply.body.unwrap().first_line_text(), "body");
    assert_eq!(reply.header.unwrap().first_line_text(), "header");
    assert_eq!(reply.agent.as_deref(), agent);
}

fn enqueue_test_lua() -> Lua {
    let lua = Lua::new();
    lua.set_app_data(SpawnQueue::new());
    lua
}

fn enqueue_dummy(lua: &Lua) -> RegistryKey {
    let func = lua.create_function(|_, _: ()| Ok(())).unwrap();
    lua.create_registry_value(func).unwrap()
}

fn set_active(lua: &Lua, cell: TaskCell) -> TaskScope {
    TaskScope::new(lua, cell)
}

#[test]
fn gate_guard_tracks_count_via_raii() {
    let g = Rc::new(gate());
    let g1 = GateGuard::new(&g);
    let g2 = GateGuard::new(&g);
    assert_eq!(g.count.get(), 2);
    drop(g1);
    assert_eq!(g.count.get(), 1);
    drop(g2);
    assert_eq!(g.count.get(), 0);
}

#[test]
fn enqueue_async_task_missing_spawn_queue_errors() {
    let lua = Lua::new();
    let key = lua
        .create_registry_value(lua.create_function(|_, _: ()| Ok(())).unwrap())
        .unwrap();
    let err = enqueue_async_task(&lua, key).unwrap_err();
    assert!(err.to_string().contains(SPAWN_QUEUE_NOT_INIT));
}

#[test_case(false, false ; "without_task_ctx_goes_to_global_queue")]
#[test_case(true, false ; "task_ctx_queues_with_inherited_cancel")]
#[test_case(true, true ; "inline_spawn_keeps_it_off_the_global_queue")]
fn enqueue_async_task_routing(in_task: bool, inline: bool) {
    let lua = enqueue_test_lua();
    let (trigger, token) = CancelToken::new();
    let scope = in_task.then(|| set_active(&lua, TaskCell::new(token, None, None)));
    if inline {
        lock_cell(scope.as_ref().unwrap().handle()).inline_spawn = Some(Vec::new());
    }

    enqueue_async_task(&lua, enqueue_dummy(&lua)).unwrap();

    let queued = lua.app_data_ref::<SpawnQueue>().unwrap().rx.try_recv().ok();
    if inline {
        assert!(queued.is_none(), "task must not reach the global queue");
        let cell = lock_cell(scope.as_ref().unwrap().handle());
        assert_eq!(cell.inline_spawn.as_ref().unwrap().len(), 1);
        return;
    }
    let queued = queued.expect("task must reach the global queue");
    if !in_task {
        assert!(queued.live_ctx.is_none());
        assert!(queued.owner.is_none());
    }
    assert!(!queued.cancel.is_cancelled());
    trigger.cancel();
    assert_eq!(queued.cancel.is_cancelled(), in_task);
}

#[test]
fn command_registration_propagates_completion_callback_clone_errors() {
    let lua = test_lua();
    let foreign_lua = Lua::new();
    let invalid = foreign_lua
        .create_registry_value(foreign_lua.create_table().unwrap())
        .unwrap();
    let commands = HashMap::from([(
        Arc::from("/complete"),
        crate::api::util::command::CommandEntry {
            wakes_agent: false,
            generation: 0,
            handler: enqueue_dummy(&lua),
            description: Arc::from("complete"),
            arguments: CommandArguments::Positional(Arc::from([
                makima_commands::PositionalArgument::required(
                    "value",
                    makima_commands::ArgumentKind::String,
                ),
            ])),
            tui_only: false,
            images: false,
            background: false,
            argument_completions: vec![Some(crate::api::util::command::ArgumentCompletion {
                completion: invalid,
                on_highlight: None,
                on_accept: None,
                on_cancel: None,
                navigation: None,
            })],
        },
    )]);
    let error = command_registrations(
        &lua,
        Some(&commands),
        &Arc::from("test"),
        &flume::unbounded().0,
        &CoalescedLatest::new(|_| false),
        &CoalescedLatest::new(|_| false),
    )
    .expect_err("invalid callback key must abort command publication");
    assert!(!error.to_string().is_empty());
}

#[test]
fn lua_completion_retains_session_across_requests_until_terminal_event() {
    let registry = CommandRegistry::new();
    let producer = registry.create_producer(ProducerPrecedence::Plugin);
    let probe = Arc::new(CompletionContextProbe::default());
    let completion: Arc<dyn CommandCompletion> = probe.clone();
    producer
        .replace(vec![Registration {
            spec: CommandSpec {
                name: Arc::from("/complete"),
                aliases: Arc::from([]),
                arguments: CommandArguments::Positional(Arc::from([
                    makima_commands::PositionalArgument::optional(
                        "value",
                        makima_commands::ArgumentKind::String,
                    )
                    .with_completion(makima_commands::CompletionPolicy::Replace),
                ])),
                docs: CommandDocs {
                    summary: Arc::from("Complete"),
                    argument_hint: None,
                },
                required_capabilities: TargetCapabilities::default(),
            },
            behavior: Arc::new(LuaCommandBehavior {
                wakes_agent: false,
                plugin: Arc::from("test-plugin"),
                command: Arc::from("/complete"),
                generation: 0,
                images: false,
                background: false,
                tx: flume::unbounded().0,
            }),
            argument_completions: vec![Some(Arc::clone(&completion))],
        }])
        .unwrap();
    let target = registry.bind_target(TargetCapabilities::default(), Arc::new(FakeCommandHost));
    let command = registry.resolve_for(&target, "/complete").unwrap();
    let session = registry.open_completion(command, target.id()).unwrap();
    for argument in ["a", "ab"] {
        assert!(matches!(
            smol::block_on(session.complete(
                Arc::from(argument),
                Arc::from(argument),
                0,
                Arc::from("build"),
            )),
            makima_commands::CompletionResult::Items(_)
        ));
    }
    let contexts = probe.0.lock_unpoisoned().clone();
    let adapter = LuaCommandCompletion {
        plugin: Arc::from("test-plugin"),
        command: Arc::from("/complete"),
        argument_index: None,
        directory_navigation: false,
        callbacks: None,
        command_generation: 0,
        command_arguments: CoalescedLatest::new(|_| false),
        command_argument_lifecycle: CoalescedLatest::new(|_| false),
        sessions: Mutex::new(HashMap::new()),
        next_session_id: AtomicU64::new(1),
    };
    let (first, _) = adapter.context(&contexts[0], CancelToken::new().0, false);
    let (second, _) = adapter.context(&contexts[1], CancelToken::new().0, false);
    let (terminal, _) = adapter.context(&contexts[1], CancelToken::new().0, true);
    let (reopened, _) = adapter.context(&contexts[1], CancelToken::new().0, false);

    assert_eq!(first.session, second.session);
    assert!(second.generation > first.generation);
    assert_eq!(terminal.session, second.session);
    assert_eq!(terminal.generation, second.generation);
    assert_ne!(reopened.session, terminal.session);
}

#[test]
fn lua_command_handler_generation_rejects_stale_requests() {
    let lua = test_lua();
    let plugin: Arc<str> = Arc::from("plugin");
    let command: Arc<str> = Arc::from("/cmd");
    let new = lua
        .create_registry_value(lua.create_function(|_, ()| Ok(())).unwrap())
        .unwrap();
    let mut commands = HashMap::new();
    commands.insert(
        command.clone(),
        crate::api::util::command::CommandEntry {
            wakes_agent: false,
            generation: 2,
            handler: new,
            description: Arc::from("new"),
            arguments: CommandArguments::raw(false),
            tui_only: false,
            images: false,
            background: false,
            argument_completions: Vec::new(),
        },
    );
    lua.set_app_data(CommandHandlerMap::from([(plugin.clone(), commands)]));
    assert!(resolve_command_handler(&lua, &plugin, &command, 1).is_none());
    assert!(resolve_command_handler(&lua, &plugin, &command, 2).is_some());
}

#[test]
fn lua_command_rejects_attachments_before_handler_dispatch() {
    let registry = CommandRegistry::new();
    let producer = registry.create_producer(ProducerPrecedence::Plugin);
    let (tx, rx) = flume::bounded(1);
    producer
        .replace(vec![Registration {
            spec: CommandSpec {
                name: Arc::from("/lua-command"),
                aliases: Arc::from([]),
                arguments: CommandArguments::raw(false),
                docs: CommandDocs {
                    summary: Arc::from("Lua command"),
                    argument_hint: None,
                },
                required_capabilities: TargetCapabilities::default(),
            },
            behavior: Arc::new(LuaCommandBehavior {
                wakes_agent: false,
                plugin: Arc::from("test-plugin"),
                command: Arc::from("/lua-command"),
                generation: 0,
                images: false,
                background: false,
                tx,
            }),
            argument_completions: Vec::new(),
        }])
        .unwrap();
    let target = registry.bind_target(TargetCapabilities::default(), Arc::new(FakeCommandHost));
    let content = makima_commands::CommandContent {
        text: Arc::from("/lua-command"),
        attachments: Arc::from([makima_commands::CommandAttachment {
            media_type: Arc::from("image/png"),
            data: Arc::from("AAAA"),
        }]),
    };

    let result = smol::block_on(registry.dispatch_input(&target, content));

    assert!(matches!(
        result,
        makima_commands::InputDispatch::Dispatched(CommandOutcome::Failed(
            CommandError::Producer(message)
        )) if message.as_ref() == LUA_COMMAND_ATTACHMENTS
    ));
    assert!(rx.is_empty());
}

/// Without this a `run_command` cycle could hop through `makima.async.run`
/// and start over at depth 0, so the cap would never trip.
#[test]
fn enqueue_async_task_inherits_command_invocation() {
    struct CaptureBehavior(flume::Sender<CommandInvocation>);
    impl CommandBehavior for CaptureBehavior {
        fn execute(
            &self,
            invocation: CommandInvocation,
        ) -> CommandFuture<Result<CommandOutcome, CommandError>> {
            self.0.send(invocation).unwrap();
            Box::pin(async { Ok(CommandOutcome::Completed) })
        }
    }

    let lua = enqueue_test_lua();
    let registry = CommandRegistry::new();
    let producer = registry.create_producer(ProducerPrecedence::Plugin);
    let (tx, rx) = flume::bounded(1);
    producer
        .replace(vec![Registration {
            spec: CommandSpec {
                name: Arc::from("/capture"),
                aliases: Arc::from([]),
                arguments: CommandArguments::raw(false),
                docs: CommandDocs {
                    summary: Arc::from("capture"),
                    argument_hint: None,
                },
                required_capabilities: TargetCapabilities::default(),
            },
            behavior: Arc::new(CaptureBehavior(tx)),
            argument_completions: Vec::new(),
        }])
        .unwrap();
    let target = registry.bind_target(TargetCapabilities::default(), Arc::new(FakeCommandHost));
    smol::block_on(registry.dispatch_input(&target, "/capture".into()));
    let invocation = rx.recv().unwrap();
    let target_id = invocation.target_id();
    let mut cell = TaskCell::new(CancelToken::none(), None, None);
    cell.command_depth = 3;
    cell.command_invocation = Some(CommandTaskInvocation { invocation });
    let _h = set_active(&lua, cell);
    enqueue_async_task(&lua, enqueue_dummy(&lua)).unwrap();

    let queue = lua.app_data_ref::<SpawnQueue>().unwrap();
    let queued = queue.rx.try_recv().unwrap();
    let invocation = queued.command_invocation.unwrap();
    assert_eq!(queued.command_depth, 3);
    assert_eq!(invocation.invocation.target_id(), target_id);
}

#[test]
fn enqueue_async_task_uses_fresh_deadline_regardless_of_parent() {
    let lua = enqueue_test_lua();
    let parent_deadline = Instant::now() - Duration::from_secs(10);
    let _h = set_active(
        &lua,
        TaskCell::new(CancelToken::none(), Some(parent_deadline), None),
    );

    let before = Instant::now();
    enqueue_async_task(&lua, enqueue_dummy(&lua)).unwrap();

    let queue = lua.app_data_ref::<SpawnQueue>().unwrap();
    let task_deadline = queue.rx.try_recv().unwrap().deadline.unwrap();
    assert!(
        task_deadline > before,
        "async task should get a fresh deadline, not inherit expired parent"
    );
}

#[test]
fn scope_drop_defers_click_clear_until_owned_tasks_release() {
    let lua = enqueue_test_lua();
    let scope = set_active(&lua, TaskCell::new(CancelToken::none(), None, None));
    let handle = Arc::clone(scope.handle());

    let buf = Arc::new(SharedBuf::new());
    buf.set_click(Arc::new(()));
    lock_cell(&handle).bufs.track_click(Arc::clone(&buf));

    enqueue_async_task(&lua, enqueue_dummy(&lua)).unwrap();
    drop(scope);

    assert!(
        buf.click().is_some(),
        "handler must survive scope drop while an owned async task is pending"
    );

    let task = lua
        .app_data_ref::<SpawnQueue>()
        .unwrap()
        .rx
        .try_recv()
        .unwrap();
    drop(task);
    assert!(
        buf.click().is_none(),
        "dropping the last owned task must clear the deferred handler"
    );
}

fn pending_task(lua: &Lua, cancel: CancelToken, deadline: Option<Instant>) -> PendingAsyncTask {
    PendingAsyncTask {
        work_fn: enqueue_dummy(lua),
        cancel,
        deadline,
        live_ctx: None,
        owner: None,
        plugin_grant: None,
        managed_turn: None,
        ancestors: Arc::default(),
        delegated_tool: None,
        command_depth: 0,
        command_invocation: None,
        pinned_target: None,
        caller: None,
        call: TaskCall::Plain,
    }
}

#[test]
fn spawn_async_task_skips_cancelled_tasks() {
    let ex = Rc::new(smol::LocalExecutor::new());
    smol::block_on(ex.run(async {
        let lua = enqueue_test_lua();
        let (trigger, token) = CancelToken::new();
        trigger.cancel();

        let g = Rc::new(gate());
        spawn_async_task(
            &lua,
            &ex,
            &g,
            &Rc::new(gate()),
            pending_task(&lua, token, None),
        );
        smol::future::yield_now().await;
        assert_eq!(g.count.get(), 0);
    }));
}

fn watchdog_lua(shutdown: bool) -> (Lua, Watchdog) {
    let lua = Lua::new();
    let watchdog = Watchdog::spawn(&lua, Arc::new(AtomicBool::new(shutdown)));
    (lua, watchdog)
}

/// Generous vs the expected kill (one poll plus [`KILL_GRACE`]); only a
/// broken watchdog gets here.
const WATCHDOG_TEST_TIMEOUT: Duration = Duration::from_secs(30);

const JIT_DEADLINE: Duration = Duration::from_millis(20);

/// `while true do end` only stops if the watchdog kills it, so run it on
/// a helper thread with a bounded wait: a broken watchdog then fails the
/// test with a reason instead of hanging the harness. The clock starts
/// before the loop can, so the reported time is a lower bound.
fn hot_loop_expecting_kill(lua: &Lua) -> (mlua::Error, Instant, Instant) {
    let f = lua.load("while true do end").into_function().unwrap();
    let (tx, rx) = flume::bounded(1);
    let start = Instant::now();
    thread::spawn(move || {
        let result = f.call::<bool>(());
        drop(tx.send((result, Instant::now())));
    });
    let (result, killed_at) = rx
        .recv_timeout(WATCHDOG_TEST_TIMEOUT)
        .expect("watchdog never killed the hot loop");
    (result.unwrap_err(), start, killed_at)
}

/// Runs long enough (50ms) to guarantee several watchdog pokes.
fn timed_loop(lua: &Lua) -> Function {
    lua.load("local t = os.clock() while os.clock() - t < 0.05 do end return true")
        .into_function()
        .unwrap()
}

fn cancelled_token() -> CancelToken {
    let (trigger, token) = CancelToken::new();
    trigger.cancel();
    token
}

fn cancelled_handle() -> TaskHandle {
    Arc::new(Mutex::new(TaskCell::new(cancelled_token(), None, None)))
}

/// A cancelled task whose cleanup grace has already run out, so the next
/// poke would kill it as cancelled unless shutdown is checked first.
fn expired_cancelled_handle() -> TaskHandle {
    let handle = cancelled_handle();
    let expired = Instant::now()
        .checked_sub(KILL_GRACE)
        .unwrap_or_else(Instant::now);
    lock_cell(&handle).kill_at.set(Some(expired));
    handle
}

/// Killing at the first armed safepoint is what froze batch's children
/// as in-progress after esc; never killing at all would leave a core
/// spinning, which [`WATCHDOG_TEST_TIMEOUT`] catches.
#[test]
fn stale_cancelled_handle_aborts_callback_after_the_grace() {
    let (lua, _watchdog) = watchdog_lua(false);
    lua.set_app_data::<TaskHandle>(cancelled_handle());

    let (err, start, killed_at) = hot_loop_expecting_kill(&lua);

    assert!(err.to_string().contains(INTERRUPT_CANCELLED_MSG));
    assert!(
        killed_at - start >= KILL_GRACE,
        "kill skipped the cleanup grace"
    );
}

/// What the watchdog decides about Lua that runs from {from} to {to} without
/// a break.
fn poke_running(cell: &TaskCell, from: Instant, to: Instant) -> Option<KillReason> {
    let pokes = std::iter::successors(Some(from), |at| Some(*at + WATCHDOG_POLL_INTERVAL));
    pokes
        .take_while(|at| *at <= to)
        .find_map(|at| cell.kill_due(at))
}

/// The grace is for Lua that runs on and on. A cleanup that waits, for a slow
/// disk or for a CPU on a busy machine, must live to hand back the output.
#[test]
fn waiting_does_not_use_up_the_kill_grace() {
    let cell = TaskCell::new(cancelled_token(), None, None);
    let start = Instant::now();
    assert_eq!(cell.kill_due(start), None);

    let resumed = start + KILL_GRACE * 10;
    assert_eq!(poke_running(&cell, resumed, resumed + KILL_GRACE / 2), None);
    assert_eq!(
        poke_running(&cell, resumed + KILL_GRACE / 2, resumed + KILL_GRACE * 2),
        Some(KillReason::Cancelled),
        "a loop must still be killed"
    );
}

/// A native call looks like a wait, so a loop of them is forgiven every round.
/// The Lua thread still has to come back, however long one round takes.
#[test]
fn a_loop_of_long_native_calls_is_still_killed() {
    const ROUND: Duration = Duration::from_secs(2);
    let cell = TaskCell::new(cancelled_token(), None, None);
    let start = Instant::now();
    let killed_at = std::iter::successors(Some(start), |at| Some(*at + ROUND))
        .find(|at| cell.kill_due(*at).is_some())
        .unwrap();
    assert!(
        killed_at - start <= MAX_FORGIVEN_WAIT + KILL_GRACE + ROUND * 2,
        "killed after {:?}",
        killed_at - start
    );
}

/// Many tasks can end with one cancel. When each of them loops, all together use
/// up one grace, and each has only a tick or two left after that.
#[test]
fn tasks_that_share_a_grace_do_not_add_up() {
    const TASKS: u32 = 10;
    let start = Instant::now();
    let (trigger, token) = CancelToken::new();
    trigger.cancel_at(start);

    let ended = (0..TASKS).fold(start, |began, _| {
        let cell = TaskCell::new(token.clone(), None, None).with_shared_grace(true);
        let soon = began + WATCHDOG_POLL_INTERVAL;
        assert_eq!(
            poke_running(&cell, began, soon),
            None,
            "no time to clean up"
        );
        std::iter::successors(Some(soon), |at| Some(*at + WATCHDOG_POLL_INTERVAL))
            .find(|at| cell.kill_due(*at).is_some())
            .unwrap()
    });

    let took = ended - start;
    assert!(took >= KILL_GRACE, "ended after {took:?}");
    assert!(
        took <= KILL_GRACE + WATCHDOG_POLL_INTERVAL * 2 * TASKS,
        "ended after {took:?}"
    );
}

/// Other tasks wait for one that runs on and on, but not for one that pauses.
#[test]
fn only_a_task_that_never_pauses_holds_the_thread() {
    let lua = Lua::new();
    let (_trigger, scope) = live_scope(&lua);
    let start = Instant::now();
    let holds = |after| lock_cell(scope.handle()).holds_thread(start + after);
    let mut runs = pin!(scope.scope_future(async {
        assert!(!holds(Duration::ZERO));
        assert!(!holds(KILL_GRACE / 2));
        smol::future::yield_now().await;
        assert!(!holds(KILL_GRACE));
        assert!(holds(KILL_GRACE * 2));
    }));

    smol::block_on(async {
        assert!(poll_once(&mut runs).await.is_none());
        runs.await;
    });
}

/// A healthy poke must leave nothing armed, or the first poke after esc
/// kills instantly instead of granting the grace.
#[test]
fn kill_grace_is_armed_once_then_renewed_per_execution_slice() {
    let (trigger, token) = CancelToken::new();
    let cell = TaskCell::new(token, None, None);
    let start = Instant::now();
    assert_eq!(cell.kill_due(start), None);
    assert!(cell.kill_at.get().is_none(), "healthy poke must not arm");

    trigger.cancel();
    assert_eq!(cell.kill_due(start), None, "first doomed poke only arms");
    assert_eq!(
        poke_running(&cell, start, start + KILL_GRACE),
        None,
        "cleanup must get a full grace counted from the cancel"
    );
    assert_eq!(
        poke_running(&cell, start + KILL_GRACE, start + KILL_GRACE * 2),
        Some(KillReason::Cancelled)
    );
    assert_eq!(
        cell.kill_due(start + KILL_GRACE * 2),
        None,
        "a raise must refill the grace for whoever catches it"
    );

    cell.renew_kill_grace();
    assert_eq!(
        cell.kill_due(start + KILL_GRACE * 2),
        None,
        "yielding must hand the task a fresh budget"
    );
}

/// A doom that lifts (a handler extending its own deadline) must take
/// its stamp with it, or the next cancel kills with no grace at all.
#[test]
fn a_lifted_doom_disarms_the_grace() {
    let start = Instant::now();
    let cell = TaskCell::new(CancelToken::none(), Some(start), None);
    assert_eq!(
        cell.kill_due(start + KILL_GRACE),
        None,
        "first doomed poke only arms"
    );

    cell.deadline.replace(Deadline::at(start + KILL_GRACE * 4));

    assert_eq!(cell.kill_due(start + KILL_GRACE * 2), None);
    assert!(cell.kill_at.get().is_none(), "healthy poke must disarm");
}

fn task_handle(cancel: CancelToken, deadline: Option<Instant>) -> TaskHandle {
    TaskCell::new(cancel, deadline, None).into_handle()
}

/// The watchdog never reaches a handler parked in an await, so this
/// race is what ends it - but not before its cleanup window, and never
/// ahead of a result the handler already produced.
#[test]
fn until_abandoned_ends_a_parked_handler_only_after_its_window() {
    let parked = std::future::pending::<()>;
    smol::block_on(async {
        let early = futures_lite::future::poll_once(until_abandoned(
            parked(),
            &task_handle(cancelled_token(), None),
        ))
        .await;
        assert!(
            early.is_none(),
            "a cancel must not abandon the handler before its window"
        );

        assert_eq!(
            until_abandoned(
                parked(),
                &task_handle(CancelToken::none(), Some(Instant::now())),
            )
            .await
            .expect_err("a lapsed deadline must end a parked handler"),
            HANDLER_TIMEOUT_MSG
        );

        until_abandoned(
            std::future::ready(()),
            &task_handle(cancelled_token(), Some(Instant::now())),
        )
        .await
        .expect("a finished handler outranks a doom in the same slice");
    });
}

#[test]
fn paused_tool_deadline_keeps_watchdog_and_parked_handler_alive() {
    const SPAN: Duration = Duration::from_secs(10);
    let start = Instant::now();
    let deadline = Deadline::at(start - SPAN);
    deadline.pause_at(start - SPAN * 2);
    let mut cell = TaskCell::new(CancelToken::none(), None, None);
    *cell.deadline.get_mut() = deadline.clone();
    let handle = cell.into_handle();
    let (release, wait) = flume::bounded::<()>(1);
    smol::block_on(async {
        let mut handler = Box::pin(until_abandoned(
            async { wait.recv_async().await.unwrap() },
            &handle,
        ));
        assert!(poll_once(handler.as_mut()).await.is_none());
        assert!(lock_cell(&handle).doomed(Instant::now()).is_none());
        release.send(()).unwrap();
        assert!(handler.await.is_ok());

        let mut parked = Box::pin(until_abandoned(pending::<()>(), &handle));
        assert!(poll_once(parked.as_mut()).await.is_none());
        deadline.resume_at(start - SPAN * 2 + SPAN / 2);
        assert_eq!(parked.await, Err(HANDLER_TIMEOUT_MSG));
        assert!(lock_cell(&handle).doomed(Instant::now()).is_some());
    });
}

/// `ctx:set_deadline` lands after the race is already armed, so the
/// arming must be revisited or a parked handler outlives its deadline.
#[test]
fn until_abandoned_re_arms_on_a_deadline_set_after_it_started() {
    let handle = task_handle(CancelToken::none(), None);
    let cell = Arc::clone(&handle);
    smol::block_on(async {
        let set = async {
            futures_lite::future::yield_now().await;
            let cell = lock_cell(&cell);
            cell.deadline.replace(Deadline::at(Instant::now()));
            cell.deadline_changed.notify(usize::MAX);
        };
        let wait = until_abandoned(std::future::pending::<()>(), &handle);
        let (_, err) = futures_lite::future::zip(set, wait).await;
        assert_eq!(
            err.expect_err("the new deadline must end the handler"),
            HANDLER_TIMEOUT_MSG
        );
    });
}

/// [`ScopedFuture`] is the one place that observes a task yielding, so
/// it is what renews the grace.
#[test]
fn scoped_future_poll_renews_kill_grace() {
    let lua = Lua::new();
    let scope = TaskScope::new(&lua, TaskCell::new(cancelled_token(), None, None));
    let handle = Arc::clone(scope.handle());
    lock_cell(&handle).kill_due(Instant::now());
    assert!(lock_cell(&handle).kill_at.get().is_some());

    smol::block_on(scope.scope_future(std::future::ready(())));

    assert!(lock_cell(&handle).kill_at.get().is_none());
}

const HOOK_MARKS: [&str; 3] = ["first", "second", "third"];
const HOOK_GOOD_MARK: &str = "good";
const HOOK_NESTED_MARK: &str = "nested";
const HOOK_RAISES: &str = "error('hook blew up')";
const HOOK_YIELDS: &str = "coroutine.yield()";
const HOOK_POLL_ROUNDS: usize = 3;
const HOOK_INNER_OUTPUT: u8 = 7;
const HOOK_NEVER_FIRED: &str = "cancel hook never fired";
const HOOK_SKIPPED_MSG: &str = "a hook registered after the bad one never fired";

fn recording_hook(lua: &Lua, tx: &flume::Sender<&'static str>, mark: &'static str) {
    let tx = tx.clone();
    let hook = lua
        .create_function(move |_, ()| {
            tx.send(mark).ok();
            Ok(())
        })
        .unwrap();
    register_cancel_hook(lua, hook).unwrap();
}

fn live_scope(lua: &Lua) -> (CancelTrigger, TaskScope) {
    let (trigger, token) = CancelToken::new();
    (
        trigger,
        TaskScope::new(lua, TaskCell::new(token, None, None)),
    )
}

/// The token is already tripped, so the cancel branch is ready on the
/// first poll and no waker round trip is needed.
fn poll_cancelled_scope_once(scope: &TaskScope) {
    let mut fut = scope.scope_future(std::future::pending::<()>());
    assert!(smol::block_on(poll_once(&mut fut)).is_none());
}

/// A hook armed after the token tripped has no transition left to ride, so
/// it fires inline, whether a plugin or another hook armed it. The nested
/// case also pins the lock discipline: `fire_cancel_hooks` must not hold
/// the cell across a hook.
#[test]
fn cancel_hook_registered_after_the_cancel_fires_inline() {
    let lua = Lua::new();
    let scope = TaskScope::new(&lua, TaskCell::new(cancelled_token(), None, None));
    let (tx, fired_rx) = flume::unbounded();
    let outer = lua
        .create_function(move |lua, ()| {
            tx.send(HOOK_GOOD_MARK).ok();
            let tx = tx.clone();
            let nested = lua.create_function(move |_, ()| {
                tx.send(HOOK_NESTED_MARK).ok();
                Ok(())
            })?;
            register_cancel_hook(lua, nested)
        })
        .unwrap();

    register_cancel_hook(&lua, outer).unwrap();

    assert_eq!(
        fired_rx.try_iter().collect::<Vec<_>>(),
        [HOOK_GOOD_MARK, HOOK_NESTED_MARK],
        "{HOOK_NEVER_FIRED}"
    );
    assert!(
        lock_cell(scope.handle()).cancel_hooks.is_empty(),
        "a hook that already fired must not be kept for the next poll"
    );
}

/// Hooks are cleanup steps stacked as the handler nests deeper, so every
/// one runs, in registration order. A hook that raises, or yields from
/// outside its coroutine, is one plugin's bug and must not cost the later
/// plugins their cleanup.
#[test_case(HOOK_RAISES ; "raising")]
#[test_case(HOOK_YIELDS ; "yielding")]
fn cancel_hooks_all_fire_in_order_despite_a_bad_one(bad_body: &str) {
    let lua = Lua::new();
    let (trigger, scope) = live_scope(&lua);
    let bad = lua.load(bad_body).into_function().unwrap();
    register_cancel_hook(&lua, bad).unwrap();
    let (fired_tx, fired_rx) = flume::unbounded();
    for mark in HOOK_MARKS {
        recording_hook(&lua, &fired_tx, mark);
    }
    trigger.cancel();

    poll_cancelled_scope_once(&scope);

    assert_eq!(
        fired_rx.try_iter().collect::<Vec<_>>(),
        HOOK_MARKS,
        "{HOOK_SKIPPED_MSG}"
    );
}

/// `scope_future` nests, a handler's scope wrapping the `gather` that
/// parks it, so several levels see the token go ready in one poll and
/// every later poll sees it ready again. Cleanup that runs twice repaints
/// over what the abandon path already put on screen.
#[test]
fn cancel_hook_fires_once_across_nested_scopes_and_repeated_polls() {
    let lua = Lua::new();
    let (trigger, scope) = live_scope(&lua);
    let (fired_tx, fired_rx) = flume::unbounded();
    recording_hook(&lua, &fired_tx, HOOK_GOOD_MARK);
    trigger.cancel();

    let mut nested = scope.scope_future(scope.scope_future(std::future::pending::<()>()));
    for _ in 0..HOOK_POLL_ROUNDS {
        assert!(smol::block_on(poll_once(&mut nested)).is_none());
    }

    assert_eq!(fired_rx.try_iter().count(), 1);
}

/// The `RegistryKey` is the last reference to a hook, so holding it pins
/// the closure and its captures for the VM's whole life. Both endings must
/// let go: fired, or dropped with a task that was never cancelled, which
/// mlua only reclaims on some later registry op.
#[test_case(true ; "after firing")]
#[test_case(false ; "when an uncancelled scope ends")]
fn cancel_hook_registry_value_is_released(cancel: bool) {
    let lua = Lua::new();
    let captured = Arc::new(());
    let held = Arc::clone(&captured);
    let (trigger, scope) = live_scope(&lua);
    let hook = lua
        .create_function(move |_, ()| {
            let _ = &held;
            Ok(())
        })
        .unwrap();
    register_cancel_hook(&lua, hook).unwrap();

    if cancel {
        trigger.cancel();
        poll_cancelled_scope_once(&scope);
    } else {
        drop(scope);
    }
    lua.gc_collect().unwrap();
    lua.gc_collect().unwrap();

    assert_eq!(Arc::strong_count(&captured), 1);
}

/// With a sibling's handle in app_data the hook would repaint the
/// sibling's bufs. The sibling has to get app_data back once the poll is
/// over, and its own hooks must not ride someone else's cancel.
#[test]
fn cancel_hook_runs_under_its_own_task_handle() {
    let lua = Lua::new();
    let (trigger, scope) = live_scope(&lua);
    let (seen_tx, seen_rx) = flume::bounded(1);
    let hook = lua
        .create_function(move |lua, ()| {
            seen_tx.send(active_task(lua)).ok();
            Ok(())
        })
        .unwrap();
    register_cancel_hook(&lua, hook).unwrap();
    let (_sibling_trigger, sibling) = live_scope(&lua);
    let (sibling_tx, sibling_rx) = flume::bounded(1);
    recording_hook(&lua, &sibling_tx, HOOK_GOOD_MARK);
    trigger.cancel();

    poll_cancelled_scope_once(&scope);

    let seen = seen_rx.try_recv().expect(HOOK_NEVER_FIRED);
    assert!(Arc::ptr_eq(&seen, scope.handle()));
    assert!(Arc::ptr_eq(&active_task(&lua), sibling.handle()));
    assert!(
        sibling_rx.try_recv().is_err(),
        "an uncancelled task's hook must not fire with a sibling's cancel"
    );
}

/// The whole point of the hook: a handler parked in an await runs no Lua
/// of its own, so only the token's waker can get its cleanup on screen
/// before the abandon window. The cancel branch and the inner future share
/// that one waker, so if firing swallowed the poll, a handler finishing
/// right after the cancel would hang instead of returning its output.
#[test]
fn cancel_hook_fires_on_a_parked_task_and_leaves_it_wakeable() {
    let lua = Lua::new();
    let (trigger, scope) = live_scope(&lua);
    let (fired_tx, fired_rx) = flume::bounded(1);
    recording_hook(&lua, &fired_tx, HOOK_GOOD_MARK);
    let (item_tx, item_rx) = flume::bounded(1);

    let out = block_on_bounded(futures_lite::future::or(
        scope.scope_future(async move { item_rx.recv_async().await.unwrap() }),
        async move {
            trigger.cancel();
            assert_eq!(fired_rx.recv_async().await.ok(), Some(HOOK_GOOD_MARK));
            item_tx.send(HOOK_INNER_OUTPUT).unwrap();
            std::future::pending().await
        },
    ));

    assert_eq!(out, HOOK_INNER_OUTPUT);
    assert!(
        lock_cell(scope.handle()).cancel_hooks.is_empty(),
        "a fired hook must not be kept for a second cancel"
    );
}

/// Order is the whole guarantee: a handler whose last await resolves on
/// the very poll the cancel lands returns straight away, and the scope
/// dropping behind it clears its hooks unfired. Firing after the inner
/// poll would skip the cleanup silently, with nothing on screen.
#[test]
fn cancel_hooks_fire_before_an_inner_future_that_is_ready_at_once() {
    let lua = Lua::new();
    let (trigger, scope) = live_scope(&lua);
    let inner_ran = Arc::new(AtomicBool::new(false));
    let seen_by_hook = Arc::clone(&inner_ran);
    let (fired_tx, fired_rx) = flume::bounded(1);
    let hook = lua
        .create_function(move |_, ()| {
            fired_tx.send(seen_by_hook.load(Ordering::SeqCst)).ok();
            Ok(())
        })
        .unwrap();
    register_cancel_hook(&lua, hook).unwrap();
    trigger.cancel();

    let out = smol::block_on(scope.scope_future(poll_fn(move |_| {
        inner_ran.store(true, Ordering::SeqCst);
        Poll::Ready(HOOK_INNER_OUTPUT)
    })));

    assert_eq!(
        out, HOOK_INNER_OUTPUT,
        "the scope must still yield the handler's result"
    );
    assert!(
        !fired_rx.try_recv().expect(HOOK_NEVER_FIRED),
        "the hook must run before the inner future gets its poll"
    );
}

/// The fire takes the whole list first, so a hook that arms another one
/// re-enters `fire_cancel_hooks` from inside itself. That must terminate
/// and leave nothing unfired; where the new hook lands among the queued
/// ones is not a promise anyone can lean on.
#[test]
fn cancel_hook_registered_mid_fire_still_fires_every_hook_once() {
    let lua = Lua::new();
    let (trigger, scope) = live_scope(&lua);
    let (fired_tx, fired_rx) = flume::unbounded();
    let tx = fired_tx.clone();
    let arming = lua
        .create_function(move |lua, ()| {
            tx.send(HOOK_MARKS[0]).ok();
            recording_hook(lua, &tx, HOOK_NESTED_MARK);
            Ok(())
        })
        .unwrap();
    register_cancel_hook(&lua, arming).unwrap();
    for mark in HOOK_MARKS.into_iter().skip(1) {
        recording_hook(&lua, &fired_tx, mark);
    }
    trigger.cancel();

    poll_cancelled_scope_once(&scope);

    let mut fired = fired_rx.try_iter().collect::<Vec<_>>();
    fired.sort_unstable();
    let mut expected = HOOK_MARKS.to_vec();
    expected.push(HOOK_NESTED_MARK);
    expected.sort_unstable();
    assert_eq!(fired, expected, "{HOOK_SKIPPED_MSG}");
    assert!(
        lock_cell(scope.handle()).cancel_hooks.is_empty(),
        "a re-entrant fire must not leave a hook behind"
    );
}

const HOOK_PARENT_MARK: &str = "parent";
const HOOK_CHILD_MARK: &str = "child";
const HOOK_CHILD_WORK: &str = "arm(); park()";
const HOOK_ARM_FN: &str = "arm";
const HOOK_PARK_FN: &str = "park";

/// A `makima.async.run` task gets its own cell but inherits the parent's
/// token, so a hook armed inside it fires on the parent's cancel even
/// though nothing else polls that task. Only its own hooks: parent and
/// siblings share that token, and reading the wrong cell would clean up
/// bufs it never owned.
#[test]
fn cancel_hook_in_a_spawned_task_fires_on_the_inherited_cancel() {
    let lua = Lua::new();
    let (trigger, parent) = live_scope(&lua);
    let (fired_tx, fired_rx) = flume::unbounded();
    recording_hook(&lua, &fired_tx, HOOK_PARENT_MARK);

    let (armed_tx, armed_rx) = flume::bounded(1);
    let tx = fired_tx.clone();
    let arm = lua
        .create_function(move |lua, ()| {
            recording_hook(lua, &tx, HOOK_CHILD_MARK);
            armed_tx.send(()).ok();
            Ok(())
        })
        .unwrap();
    let park = lua
        .create_async_function(|_, ()| std::future::pending::<Result<(), mlua::Error>>())
        .unwrap();
    lua.globals().set(HOOK_ARM_FN, arm).unwrap();
    lua.globals().set(HOOK_PARK_FN, park).unwrap();
    let work_fn = lua
        .create_registry_value(lua.load(HOOK_CHILD_WORK).into_function().unwrap())
        .unwrap();
    let task = PendingAsyncTask {
        work_fn,
        cancel: lock_cell(parent.handle()).cancel.clone(),
        deadline: None,
        live_ctx: None,
        owner: None,
        plugin_grant: None,
        managed_turn: None,
        ancestors: Arc::default(),
        delegated_tool: None,
        command_depth: 0,
        command_invocation: None,
        pinned_target: None,
        caller: None,
        call: TaskCall::Plain,
    };
    let ex = Rc::new(smol::LocalExecutor::new());
    block_on_bounded(ex.run(async {
        spawn_async_task(&lua, &ex, &Rc::new(gate()), &Rc::new(gate()), task);
        armed_rx.recv_async().await.unwrap();
        trigger.cancel();
        assert_eq!(fired_rx.recv_async().await.ok(), Some(HOOK_CHILD_MARK));
    }));

    assert!(
        fired_rx.is_empty(),
        "the parent's hook must not ride the child's fire"
    );

    poll_cancelled_scope_once(&parent);

    assert_eq!(
        fired_rx.try_iter().collect::<Vec<_>>(),
        [HOOK_PARENT_MARK],
        "the parent must fire its own hook, once, and not the child's"
    );
}

const DISPATCH_TEST_JOB: &str = "sleep 1";
const DISPATCH_TEST_PLUGIN: &str = "shell";
const DISPATCH_TEST_TOOL: &str = "run";
const DISPATCH_TEST_DEADLINE_SECS: u64 = 7;

/// Drives the job-polling loop of [`dispatch_async`] to its reply. The
/// cell needs a live job or the loop is never entered. Helper thread
/// again: `timeout_reply` locks the very cell the loop inspects, so a
/// regression there deadlocks and must fail rather than hang the suite.
fn drive_dispatch(cell: TaskCell) -> Result<String, String> {
    drive_dispatch_with(cell, |_, _| {})
}

/// `setup` runs on the dispatch thread, standing in for a handler that
/// armed cancel hooks.
fn drive_dispatch_with(
    cell: TaskCell,
    setup: impl FnOnce(&Lua, flume::Sender<ToolCallReply>) + Send + 'static,
) -> Result<String, String> {
    let (tx, rx) = flume::bounded(1);
    thread::spawn(move || {
        let lua = Lua::new();
        let scope = TaskScope::new(&lua, cell);
        let owner = JobOwner::Task(lock_cell(scope.handle()).id);
        with_jobs(&lua, |store| {
            store.start(
                owner,
                DISPATCH_TEST_JOB,
                JobSpawn::default(),
                JobCallbacks::default(),
                Shell::default(),
            )
        })
        .unwrap();
        let (finish_tx, finish_rx) = flume::bounded(1);
        setup(&lua, finish_tx);

        let reply = smol::block_on(dispatch_async(
            &lua,
            Arc::clone(scope.handle()),
            DISPATCH_TEST_PLUGIN,
            DISPATCH_TEST_TOOL,
            finish_rx,
        ));
        drop(tx.send(reply.result));
    });
    rx.recv_timeout(WATCHDOG_TEST_TIMEOUT)
        .expect("dispatch_async never replied: the cell lock is likely held across the reply")
}

/// A timed-out async tool must report the timeout the bash plugin's
/// `restore` parses, and must not wedge the whole Lua thread on the
/// non-reentrant cell mutex while doing it.
#[test]
fn dispatch_async_replies_with_timeout_without_deadlocking() {
    let cell = TaskCell::new(CancelToken::none(), Some(Instant::now()), None);
    cell.deadline_secs.set(Some(DISPATCH_TEST_DEADLINE_SECS));

    let result = drive_dispatch(cell);

    assert_eq!(
        result,
        Err(format!(
            "tool {DISPATCH_TEST_PLUGIN}.{DISPATCH_TEST_TOOL} timed out after {DISPATCH_TEST_DEADLINE_SECS}s"
        ))
    );
}

/// Esc on an async tool whose deadline also lapsed must say "cancelled",
/// not "timed out after 0s": the handler already returned, so there is
/// nothing left to clean up. A loop that honored the grace would skip the
/// kill and fall through to the finish check, which replies with the
/// nil-without-finish error instead.
#[test]
fn dispatch_async_cancel_outranks_deadline_with_no_grace() {
    let cell = TaskCell::new(cancelled_token(), Some(Instant::now()), None)
        .with_kill_grace(WATCHDOG_TEST_TIMEOUT * 2);

    let result = drive_dispatch(cell);

    assert_eq!(result, Err(CANCELLED_MSG.to_owned()));
}

const PARTIAL_REPLY_OUTPUT: &str = "partial output";

/// A doomed handler's cancel hooks get the last word: the reply they
/// queue carries the output the user already saw, so it must beat the
/// generic cancelled/timeout error. The reason they are handed is what
/// lets a tool word its marker.
#[test_case(true, CANCELLED_MSG ; "cancelled")]
#[test_case(false, HANDLER_TIMEOUT_MSG ; "deadline")]
fn dispatch_async_prefers_the_reply_its_cancel_hooks_queued(
    cancelled: bool,
    expected_reason: &str,
) {
    let cell = if cancelled {
        TaskCell::new(cancelled_token(), None, None)
    } else {
        let cell = TaskCell::new(CancelToken::none(), Some(Instant::now()), None);
        cell.deadline_secs.set(Some(DISPATCH_TEST_DEADLINE_SECS));
        cell
    };

    let result = drive_dispatch_with(cell, |lua, finish_tx| {
        let hook = lua
            .create_function(move |_, reason: String| {
                finish_tx
                    .send(ToolCallReply::err(format!(
                        "{PARTIAL_REPLY_OUTPUT}:{reason}"
                    )))
                    .ok();
                Ok(())
            })
            .unwrap();
        register_cancel_hook(lua, hook).unwrap();
    });

    assert_eq!(
        result,
        Err(format!("{PARTIAL_REPLY_OUTPUT}:{expected_reason}"))
    );
}

#[test]
fn delivery_scope_refuses_job_ownership() {
    let lua = Lua::new();

    let scope = TaskScope::delivery(&lua);
    assert!(active_task_id(&lua).is_some());
    assert!(job_task_id(&lua).is_none());
    drop(scope);

    let scope = TaskScope::detached(&lua);
    assert_eq!(job_task_id(&lua), active_task_id(&lua));
    drop(scope);
}

#[test]
fn fresh_task_scope_shields_callback_from_stale_cancelled_handle() {
    let (lua, _watchdog) = watchdog_lua(false);
    lua.set_app_data::<TaskHandle>(cancelled_handle());

    let scope = TaskScope::detached(&lua);
    let result = timed_loop(&lua).call::<bool>(());
    drop(scope);

    assert!(result.unwrap());
}

#[test]
fn host_autocmd_runs_after_an_unrelated_task_is_cancelled() {
    const EVENT: &str = crate::agent_autocmd::TURN_END_EVENT;
    const PLUGIN: &str = "test_autocmd";

    let lua = enqueue_test_lua();
    let (ran, observed) = flume::bounded(1);
    let callback = lua
        .create_function(move |_, (event, _): (Table, LuaValue)| {
            let _ = ran.try_send(event.get::<String>("event")?);
            Ok(())
        })
        .unwrap();
    let mut store = AutocmdStore::default();
    store.register(
        EVENT.into(),
        AutocmdEntry::new(
            next_autocmd_id(),
            callback,
            Arc::from(PLUGIN),
            false,
            None,
            None,
        ),
    );
    lua.set_app_data(store);
    lua.set_app_data::<TaskHandle>(expired_cancelled_handle());
    lua.exec_raw_lua(|raw| store_interrupt(raw.state(), Some(watchdog_interrupt)));

    dispatch_host_autocmd(&lua, EVENT, &Value::Null, None);
    let task = lua
        .app_data_ref::<SpawnQueue>()
        .unwrap()
        .rx
        .try_recv()
        .unwrap();
    let ex = Rc::new(smol::LocalExecutor::new());
    let gate = Rc::new(InflightGate::new(lua.clone()));
    let callbacks = Rc::new(InflightGate::new(lua.clone()));
    smol::block_on(ex.run(async {
        spawn_async_task(&lua, &ex, &gate, &callbacks, task);
        callbacks.drain().await;
    }));
    assert_eq!(observed.try_recv().unwrap(), EVENT);
}

/// Session reset mid-turn leaves the cancelled handle of the doomed tool
/// task in app_data (scopes restore their captured prev). The splash pull
/// is the hot host-side slot call; unscoped, the watchdog interrupts the
/// render and the UI reads the raise as a missing renderer, suppressing
/// the splash on the fresh empty session.
#[test]
fn splash_frame_survives_a_stale_cancelled_handle() {
    let (lua, _watchdog) = watchdog_lua(false);
    lua.set_app_data(crate::api::slot::SlotStore::new(Arc::default()));
    let render = lua
        .load(
            // Long enough that a watchdog poke is armed while the slot
            // runs; the armed one-shot then kills at the first safepoint
            // if the call sits under the doomed handle.
            "local t = os.clock() while os.clock() - t < 0.1 do end \
                 return { { { glyphs = 'makima', style = '#ffffff' } } }",
        )
        .into_function()
        .unwrap();
    {
        let mut store = lua.app_data_mut::<crate::api::slot::SlotStore>().unwrap();
        store.slots.insert(
            "splash.render".to_owned(),
            crate::api::slot::SlotEntry {
                owner: Some(Arc::from("splash")),
                default: Some(render),
                requires: None,
                layers: Vec::new(),
            },
        );
    }
    let handle = cancelled_handle();
    lua.set_app_data::<TaskHandle>(Arc::clone(&handle));
    lock_cell(&handle).kill_at.set(Some(Instant::now()));

    // A starved runner can overrun the wall-clock deadline, which yields
    // `Unknown`; only a kill under the stale handle reads as `Missing`.
    let frame = smol::block_on(splash_frame(&lua, 80, 24, 0.0, 1.0));
    assert!(
        !matches!(frame, SplashPull::Missing),
        "watchdog killed the render under the stale handle"
    );
}

#[test]
fn runaway_splash_render_is_killed_and_lua_recovers() {
    const GLYPHS: &str = "recovered";

    let (tx, rx) = flume::bounded(1);
    thread::spawn(move || {
        let (lua, _watchdog) = watchdog_lua(false);
        lua.set_app_data(crate::api::slot::SlotStore::new(Arc::default()));
        let runaway = lua.load("while true do end").into_function().unwrap();
        {
            let mut store = lua.app_data_mut::<crate::api::slot::SlotStore>().unwrap();
            store.slots.insert(
                "splash.render".to_owned(),
                crate::api::slot::SlotEntry {
                    owner: Some(Arc::from("splash")),
                    default: Some(runaway),
                    requires: None,
                    layers: Vec::new(),
                },
            );
        }

        let runaway_frame = smol::block_on(splash_frame(&lua, 80, 24, 0.0, 1.0));
        let operation = lua.load("return 6 * 7").eval::<i64>().unwrap();
        let recovered = lua
            .load(format!(
                "return {{ {{ {{ glyphs = '{GLYPHS}', style = '#ffffff' }} }} }}"
            ))
            .into_function()
            .unwrap();
        lua.app_data_mut::<crate::api::slot::SlotStore>()
            .unwrap()
            .slots
            .get_mut("splash.render")
            .unwrap()
            .default = Some(recovered);
        let recovered_frame = smol::block_on(splash_frame(&lua, 80, 24, 0.0, 1.0));
        drop(tx.send((runaway_frame, operation, recovered_frame)));
    });

    let (runaway_frame, operation, recovered_frame) = rx
        .recv_timeout(WATCHDOG_TEST_TIMEOUT)
        .expect("runaway splash render monopolized the Lua thread");
    assert!(
        matches!(runaway_frame, SplashPull::Unknown),
        "an overrun must ask for a retry, not report a dead renderer"
    );
    assert_eq!(operation, 42);
    assert_eq!(recovered_frame.frame().unwrap().rows[0].glyphs, GLYPHS);
}

#[test]
fn shutdown_flag_aborts_callback_even_with_fresh_scope() {
    let (lua, _watchdog) = watchdog_lua(true);

    let scope = TaskScope::detached(&lua);
    let (err, _, _) = hot_loop_expecting_kill(&lua);
    drop(scope);

    assert!(err.to_string().contains(INTERRUPT_SHUTDOWN_MSG));
}

/// Shutdown is checked before the task cell, so a reload or a quit never
/// queues behind the cleanup grace of every cancelled runaway. The grace
/// has already run out, so a cell-first check would kill the loop as
/// cancelled; only the shutdown message proves shutdown was consulted
/// first, with no wall-clock bound.
#[test]
fn shutdown_outranks_the_cleanup_grace() {
    let (lua, _watchdog) = watchdog_lua(true);
    lua.set_app_data::<TaskHandle>(expired_cancelled_handle());

    let (err, _, _) = hot_loop_expecting_kill(&lua);

    assert!(err.to_string().contains(INTERRUPT_SHUTDOWN_MSG));
}

/// JIT-compiled code must still hit the interrupt, and the timeout
/// path gets the same cleanup grace as the cancel path: a timed-out
/// handler also has children to settle and a buf to rerender.
#[test]
fn jit_busy_loop_killed_a_grace_after_the_deadline() {
    let (lua, _watchdog) = watchdog_lua(false);
    install_compiler(&lua, true);

    let deadline = Instant::now() + JIT_DEADLINE;
    let cell = TaskCell::new(CancelToken::none(), Some(deadline), None);
    lua.set_app_data::<TaskHandle>(Arc::new(Mutex::new(cell)));

    let (err, _, killed_at) = hot_loop_expecting_kill(&lua);

    assert!(err.to_string().contains(INTERRUPT_DEADLINE_MSG));
    assert!(
        killed_at >= deadline + KILL_GRACE,
        "kill skipped the cleanup grace"
    );
}

#[test]
fn spawn_async_task_runs_and_decrements_gate() {
    let ex = Rc::new(smol::LocalExecutor::new());
    smol::block_on(ex.run(async {
        let lua = enqueue_test_lua();
        let task = pending_task(
            &lua,
            CancelToken::none(),
            Some(Instant::now() + Duration::from_secs(5)),
        );

        let g = Rc::new(gate());
        spawn_async_task(&lua, &ex, &g, &Rc::new(gate()), task);

        for _ in 0..10 {
            smol::future::yield_now().await;
            if g.count.get() == 0 {
                return;
            }
        }
        panic!("gate count never reached 0 after draining");
    }));
}

/// Restoring a long session can hold every slot of the gate, and the names of messages go past it.
#[test]
fn a_message_label_is_answered_while_the_gate_is_full() {
    const LABEL: &str = "m-1";
    const FULL: &str = "every slot is held";
    let directory = tempfile::tempdir().unwrap();
    let runtime = empty_runtime(Arc::new(ToolRegistry::new()), directory.path());
    let source = format!(
        r#"
        held, released = 0, false
        for _ = 1, {MAX_INFLIGHT_TOOLS} do
          makima.defer_fn(function()
            held = held + 1
            if held == {MAX_INFLIGHT_TOOLS} then makima.notify("{FULL}") end
            while not released do makima.async.sleep(1) end
          end, 0)
        end
        makima.ui.set_assistant_label(function()
          released = true
          return "{LABEL}"
        end)"#
    );
    load_plugin(&runtime, "holds", source);
    loop {
        let action = runtime.ui_action_rx.recv_timeout(HANG_GUARD).unwrap();
        if matches!(action, UiAction::Notice { text, .. } if text == FULL) {
            break;
        }
    }
    let (reply, label) = flume::bounded(1);
    let ctx = MessageLabelContext {
        agent: MessageLabelAgent {
            id: AgentId::generate(),
            name: None,
            parent: None,
        },
        model: ModelReport::Unresolved(ModelSelection {
            model: ModelId::new("p", LABEL),
            settings: ModelSettings::default(),
        }),
        mode: "build".into(),
        generation: 1,
    };
    runtime.lanes.post(Request::MessageLabel {
        label: MessageLabel::Assistant,
        ctx: Box::new(ctx),
        reply: reply_to(reply),
    });
    assert_eq!(
        label.recv_timeout(HANG_GUARD).unwrap().as_deref(),
        Some(LABEL)
    );
}

#[test]
fn defer_queue_cancels_only_the_doomed_plugins_timers() {
    let lua = Lua::new();
    let queue = DeferQueue::new();
    let timer = |plugin: &str| {
        let cancel = Arc::new(AtomicBool::new(false));
        let queued = queue.push(DeferredCallback {
            func: lua.create_registry_value(true).unwrap(),
            delay: Duration::ZERO,
            plugin: Arc::from(plugin),
            cancel: Arc::clone(&cancel),
        });
        assert!(queued.is_ok(), "the queue is unbounded");
        cancel
    };
    let doomed = timer("memory");
    let bystander = timer("other");

    queue.cancel_plugin("memory");
    assert!(doomed.load(Ordering::Acquire));
    assert!(!bystander.load(Ordering::Acquire));

    queue.forget(&bystander);
    queue.cancel_plugin("other");
    assert!(
        !bystander.load(Ordering::Acquire),
        "a timer past the gate is running, not pending"
    );
}

fn with_live_ctx<R>(lua: &Lua, f: impl FnOnce(&CallFeed) -> R) -> Option<R> {
    let handle = lua.app_data_ref::<TaskHandle>()?;
    lock_cell(&handle).live.as_deref().map(f)
}
