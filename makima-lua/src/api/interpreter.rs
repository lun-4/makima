//! Runs Python in the monty sandbox with Lua fns as tools. Monty blocks on
//! a `smol::unblock` thread. Stdout and tool-call batches share one FIFO
//! channel so ordering is preserved and cancellation (dropped channel) makes
//! the blocked thread unwind instead of leaking.

use std::collections::HashMap;
use std::time::Duration;

use futures::future::join_all;
use makima_agent::cancel::CancelToken;
use makima_agent::tools::interpreter_bridge::build_tool_input;
use makima_interpreter::error::InterpreterError;
use makima_interpreter::runner::{self, ToolFn};
use makima_interpreter::{AsyncResolver, PendingCall};
use makima_lua_macro::{lua_fn, lua_table};
use mlua::{FromLua, Function, Lua, Result as LuaResult, Value as LuaValue};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::api::util::convert::{json_to_lua, lua_tool_result};
use crate::api::util::lua_serde::{from_lua_data, into_lua_serde, table_expected};
use crate::api::util::pair::Pair;
use crate::plugin_permissions::PluginPermissions;
use crate::runtime::{TaskHandle, lock_cell};

const BRIDGE_CLOSED: &str = "tool bridge closed (cancelled)";
const OPTS_TYPE: &str = "interpreter.run opts";
const ON_OUTPUT_KEY: &str = "on_output";
const TOOLS_KEY: &str = "tools";
const ON_OUTPUT_REQUIRED: &str = "interpreter.run: 'on_output' is required";

type CallResults = Vec<(u32, Result<Value, String>)>;

enum BridgeMsg {
    Line(String),
    Calls(Vec<PendingCall>, flume::Sender<CallResults>),
}

#[derive(Deserialize)]
struct InterpreterRunFields {
    timeout: u64,
    max_memory_mb: usize,
    #[serde(default)]
    preamble: String,
}

struct InterpreterRunOpts {
    fields: InterpreterRunFields,
    on_output: Function,
    tools: HashMap<String, Function>,
}

impl FromLua for InterpreterRunOpts {
    fn from_lua(value: LuaValue, _: &Lua) -> LuaResult<Self> {
        let LuaValue::Table(opts) = &value else {
            return Err(table_expected(&value, OPTS_TYPE));
        };
        let on_output = opts
            .get::<Option<Function>>(ON_OUTPUT_KEY)?
            .ok_or_else(|| mlua::Error::runtime(ON_OUTPUT_REQUIRED))?;
        let tools = opts
            .get::<Option<HashMap<String, Function>>>(TOOLS_KEY)?
            .unwrap_or_default();
        Ok(Self {
            fields: from_lua_data(value)?,
            on_output,
            tools,
        })
    }
}

#[derive(Default, Serialize)]
struct InterpreterResult {
    stdout: Option<String>,
    output: Option<String>,
}

into_lua_serde!(InterpreterResult);

fn forward_calls(
    tx: &flume::Sender<BridgeMsg>,
    calls: Vec<PendingCall>,
) -> Result<CallResults, InterpreterError> {
    let (reply_tx, reply_rx) = flume::bounded(1);
    tx.send(BridgeMsg::Calls(calls, reply_tx))
        .map_err(|_| InterpreterError::Runtime(BRIDGE_CLOSED.into()))?;
    reply_rx
        .recv()
        .map_err(|_| InterpreterError::Runtime(BRIDGE_CLOSED.into()))
}

async fn call_lua_tool(lua: Lua, f: Option<Function>, pc: &PendingCall) -> Result<Value, String> {
    let Some(f) = f else {
        return Err("unknown tool".to_owned());
    };
    let input = build_tool_input(&pc.args, &pc.kwargs)?;
    let arg = json_to_lua(&lua, &input).map_err(|e| e.to_string())?;
    let values = f
        .call_async::<mlua::MultiValue>(arg)
        .await
        .map_err(|e| e.to_string())?;
    lua_tool_result(values).map(Value::String)
}

/// Run Python code in a sandboxed interpreter with memory and time limits.
/// Stdout lines are streamed to your {on_output} callback as they are produced.
/// If the Python code calls tools, those calls are dispatched to the Lua
/// functions you provide in {opts}.tools.
///
/// The result table has optional fields: `stdout` (string, trimmed combined
/// output) and `output` (string, the final expression value). On error, the
/// table is empty and the second return value is the error message.
///
/// @param code string Python source code to execute.
/// @param opts table Required fields:
///   `timeout` (integer) - execution time limit in seconds.
///   `max_memory_mb` (integer) - memory limit in megabytes.
///   `on_output` (function) - called with each stdout line (string) as it is
///     produced. Must not yield.
/// Optional fields:
///   `preamble` (string?) - Python source (imports, helpers) compiled ahead of
///     {code}. Tracebacks are rebased so line 1 is {code} line 1.
///   `tools` (table?) - map of `name -> function` for tools the sandbox may call.
///     Each function receives the tool input table and must return `(string)` or
///     `(nil, err)`. Tool calls are batched and dispatched concurrently.
/// @return (table, string?) Result table, plus an error string on failure.
/// @example
/// local result, err = makima.interpreter.run("print(2 + 2)", {
///   timeout = 30,
///   max_memory_mb = 256,
///   on_output = function(line) print("py: " .. line) end,
/// })
/// if err then error(err) end
/// if result.stdout then print(result.stdout) end
#[lua_fn(guard = Run, name = "run")]
async fn interpreter_run(
    lua: Lua,
    code: String,
    opts: InterpreterRunOpts,
) -> LuaResult<Pair<InterpreterResult>> {
    let InterpreterRunOpts {
        fields:
            InterpreterRunFields {
                timeout: timeout_secs,
                max_memory_mb,
                preamble,
            },
        on_output,
        tools: fns,
    } = opts;
    let names: Vec<String> = fns.keys().cloned().collect();

    let cancel = lua
        .app_data_ref::<TaskHandle>()
        .map(|h| lock_cell(&h).cancel.clone())
        .unwrap_or_else(CancelToken::none);

    let timeout = Duration::from_secs(timeout_secs);
    let limits = runner::limits(timeout, max_memory_mb * 1024 * 1024);

    let (tx, rx) = flume::unbounded::<BridgeMsg>();
    let run = smol::unblock(move || {
        let tools: HashMap<String, ToolFn> = names
            .into_iter()
            .map(|name| {
                let tx = tx.clone();
                let f: ToolFn = Box::new(
                    move |fn_name: &str, args: Vec<Value>, kwargs: Vec<(String, Value)>| {
                        let call = PendingCall {
                            call_id: 0,
                            name: fn_name.to_owned(),
                            args,
                            kwargs,
                        };
                        forward_calls(&tx, vec![call])
                            .map_err(|e| e.to_string())?
                            .pop()
                            .map(|(_, r)| r)
                            .unwrap_or_else(|| Err(BRIDGE_CLOSED.into()))
                    },
                );
                (name, f)
            })
            .collect();
        let resolver: AsyncResolver = {
            let tx = tx.clone();
            Box::new(move |pending| forward_calls(&tx, pending))
        };

        let mut flushed = 0usize;
        let result = runner::run(
            &code,
            &preamble,
            &tools,
            Some(&resolver),
            limits,
            &mut |chunk| {
                flushed += chunk.len();
                for line in chunk.lines() {
                    let _ = tx.send(BridgeMsg::Line(line.to_owned()));
                }
            },
        )
        .map_err(|e| e.to_string());
        if let Ok(ir) = &result {
            for line in ir.stdout[flushed..].lines() {
                let _ = tx.send(BridgeMsg::Line(line.to_owned()));
            }
        }
        result
    });

    let recv_loop = async {
        while let Ok(msg) = rx.recv_async().await {
            match msg {
                BridgeMsg::Line(line) => on_output.call::<()>(line)?,
                BridgeMsg::Calls(batch, reply) => {
                    let futs = batch.into_iter().map(|pc| {
                        let f = fns.get(&pc.name).cloned();
                        let lua = lua.clone();
                        // Name the tool on every failure: neither a traceback nor a
                        // list of gathered results says which call broke.
                        async move {
                            let result = call_lua_tool(lua, f, &pc).await;
                            (pc.call_id, result.map_err(|e| format!("{}: {e}", pc.name)))
                        }
                    });
                    let _ = reply.send(join_all(futs).await);
                }
            }
        }
        Ok::<(), mlua::Error>(())
    };

    // A cancel comes back as a pair error, not a raise, so the caller can
    // still report the lines it streamed before the cut.
    let (result, cb) = match cancel.race(futures_lite::future::zip(run, recv_loop)).await {
        Ok(v) => v,
        Err(e) => return Ok((None, Some(e))),
    };
    cb?;

    match result {
        Ok(ir) => Ok((
            Some(InterpreterResult {
                stdout: (!ir.stdout.is_empty()).then(|| ir.stdout.trim_end().to_owned()),
                output: ir.output.map(|val| val.to_string()),
            }),
            None,
        )),
        Err(e) => Ok((Some(InterpreterResult::default()), Some(e))),
    }
}

lua_table! {
    /// Run Python code in a memory-safe, time-limited sandbox.
    ///
    /// The sandbox uses the monty interpreter. Python code can call back into
    /// Lua-defined tools, and stdout is streamed line by line.
    ///
    /// ```lua
    /// local r, err = makima.interpreter.run("print('hello')", {
    ///   timeout = 10,
    ///   max_memory_mb = 128,
    ///   on_output = function(line) print(line) end,
    /// })
    /// ```
    "makima.interpreter" => pub(crate) fn create_interpreter_table(perms: &PluginPermissions), DOCS [
        interpreter_run(perms),
    ]
}
