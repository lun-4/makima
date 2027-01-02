use crate::support;

use makima_lua::test_support::PluginHostTestExt;
use std::{
    path::Path,
    sync::{Arc, Mutex},
};

use crate::support::{CannedProvider, RestartHost, RestartOptions, TestSession};
use makima_agent::session::writer::forget;
use makima_agent::{
    AgentActorHandle, AgentConfig, AgentId, AgentInput, AgentRef, ConfigChange, McpSession,
    SubmitWhen, TurnOutcome, WakeError,
    manager::{AgentIncarnation, ReactivationError},
    mcp::{
        TOOL_SEARCH_TOOL_NAME,
        test_support::{stub_session_with_result, stub_upfront_session_with_result},
    },
    permissions::{PermissionCheck, PermissionSnapshot},
    session::coordinator::SessionCoordinatorHandle,
    test_util::replayed_records,
    tools::{BASH_TOOL_NAME, BATCH_TOOL_NAME, CODE_EXECUTION_TOOL_NAME, ToolContext},
};
use makima_client::answer_models;
use makima_commands::CommandInvocation;
use makima_config::ToolKey;
use makima_domain::id::{MakimaId, SessionRef};
use makima_lua::test_support::bounded;
use makima_lua::{
    orchestration::{AgentOrchestration, OrchestrationServices, TrustedTarget},
    test_support::{InMemoryFs, run_command},
};
use makima_providers::{
    AgentError, ContentBlock, Effort, Invocation, Message, Model, ModelInfo, ModelSelectionPatch,
    ModelSettings, ModelTiers, PreparedProvider, ProviderBackend, ProviderEvent, ProviderRegistry,
    RegisteredProvider, RequestDelivery, StreamResponse, ThinkingConfig,
    login::{AuthSpec, AuthState, AuthStatus, InteractionService},
    provider::{BoxFuture, Provider},
};
use makima_storage::session_state::{SessionStateView, StoredAgentLifecycle};
use makima_storage::store::StoredRecord;
use makima_storage::{
    StateDir, sessions::StoredEffect, sessions::StoredMode, sessions::StoredRule,
};
use serde_json::{Value, json};
use test_case::test_case;

const PLUGIN: &str = "restart_probe";
const TOOL: &str = "restart_probe";
const SAVED_MESSAGE: &str = "published before restart";
const UNSAVED_MESSAGE: &str = "unpublished before restart";
const ANSWER: &str = "answered";
const FILE_BODY: &str = "Lua file survives VM replacement";
const FILE_NAME: &str = "plugin-data.txt";
const PLUGIN_SOURCE: &str = r#"
local calls = 0
makima.api.register_tool({
    name = "restart_probe",
    description = "probe a fresh VM and its file backend",
    schema = { type = "object", properties = { path = { type = "string" } }, required = { "path" } },
    handler = function(input)
        calls = calls + 1
        local body, err = makima.fs.read(input.path)
        assert(body, err)
        assert(makima.fs.write(input.path, body))
        return tostring(calls) .. ":" .. body
    end,
})
"#;

const COMMAND: &str = "/restart_run";
const CHILD_MODEL: &str = "anthropic/claude-haiku-4-5";
const UPDATED_CHILD_MODEL: &str = "anthropic/claude-opus-4-8";
const REPLY: &str = "restart child completed";
const LOCAL_REPLY: &str = "resident closure executed";
const SAVED_IDS: &str = "saved-agent.json";
const NOT_RESTORABLE: &str = "not_restorable: agent uses plugin-local tools";
const RETIRED: &str = "retired";
const TOOL_UNAVAILABLE: &str = "tool_unavailable: restart_echo";
const MODEL_UNAVAILABLE: &str = "model_unavailable";
const PROVIDER_UNAVAILABLE: &str = "provider_unavailable";
const DISCOVERY_ERROR: &str = "model discovery failed";
const ACTIVATION_INSTALL_ERROR: &str = "reactivation registration failed";
const REPLACEMENT_HANDLER: &str = "replacement registry handler executed";
const CUSTOM_MODE: &str = "restart_audit";
const SAVED_DIRECTIVE: &str = "Saved audit directive, not the current registry definition.";
const CHANGED_DIRECTIVE: &str = "Changed audit directive must not replace the snapshot.";
const OPTION: &str = "restart_probe.choice";
const TRANSIENT_OPTION: &str = "restart_probe.transient";
const INITIAL_OPTION_VALUE: &str = "initial";
const SAVED_OPTION_VALUE: &str = "saved";
const PERMISSION_TOOL: &str = "restart_permissions";
const ALLOWED_SCOPE: &str = "allowed";
const DENIED_SCOPE: &str = "denied";
const MCP_TOOL: &str = "server__lookup";
const SPAWN_MCP_GRANDCHILD_TOOL: &str = "spawn_mcp_grandchild";
const MCP_KEY: &str = "server.lookup";
const MCP_SERVER_KEY: &str = "server.*";
/// How a `tool_search` catalog names {MCP_TOOL}.
const MCP_CATALOG_NAME: &str = "lookup";
const OTHER_MCP_TOOL: &str = "server__other";
const OTHER_MCP_KEY: &str = "server.other";
const OTHER_MCP_CATALOG_NAME: &str = "other";
const OTHER_MCP_DESCRIPTION: &str = "a second MCP definition";
const MCP_REFUSED: &str = "tool not available for this agent: server__lookup";
const MCP_DESCRIPTION: &str = "saved MCP lookup definition";
const MCP_OLD_REPLY: &str = "MCP before restart";
const MCP_FRESH_REPLY: &str = "fresh MCP transport after restart";
const MCP_UNAVAILABLE: &str = "mcp_unavailable: server";
const BATCH_SOURCE: &str = include_str!("../../../plugins/batch/init.lua");
const CODE_EXECUTION_SOURCE: &str = include_str!("../../../plugins/code_execution/init.lua");
const INHERITING_TOOL: &str = "restart_inherited";
const BASH_RAN: &str = "stand-in shell ran";
const BASH_REFUSED: &str = "tool not available for this agent: bash";
const BASH_UNBOUND: &str = "name 'bash' is not defined";
const CONCURRENT_MESSAGES: [&str; 2] = [
    "first concurrent restart send",
    "second concurrent restart send",
];
const OPTION_SOURCE: &str = r#"
makima.api.register_session_option({
    id = "restart_probe.choice", name = "Restart choice", description = "Persistent restart choice",
    category = "mode", persistent = true, initial_value = "initial",
    values = { { value = "initial", name = "Initial" }, { value = "saved", name = "Saved" } },
})
makima.api.register_session_option({
    id = "restart_probe.transient", name = "Transient choice", description = "Reset on restart",
    category = "mode", persistent = false, initial_value = "initial",
    values = { { value = "initial", name = "Initial" }, { value = "saved", name = "Saved" } },
})
"#;
const PERMISSION_SOURCE: &str = r#"
local function permissions(ctx)
    local function allowed(scope, force)
        return makima.agent.permission_prompt(ctx, {
            tool = "restart_permissions", scopes = { scope }, force_prompt = force,
        }) == true
    end
    return { allowed = allowed("allowed", false), denied = not allowed("denied", false) }
end
makima.api.register_tool({
    name = "restart_permissions", description = "read shared permission policy",
    schema = { type = "object", properties = {} },
    handler = function(_, ctx) return makima.json.encode(permissions(ctx)) end,
})
"#;
const ECHO_PLUGIN_SOURCE: &str = r#"
makima.api.register_tool({
    name = "restart_echo", description = "read the executing child's restored context",
    schema = { type = "object", properties = {} },
    handler = function(_, ctx)
        local selection = ctx:model()
        return makima.json.encode({ model = selection.provider .. "/" .. selection.id, thinking = selection.thinking, fast = selection.fast,
            workflow = ctx:workflow(), mode = ctx:mode(), cwd = assert(ctx:resolve_path(".")) })
    end,
})
"#;
const BASH_SOURCE: &str = r#"
makima.api.register_tool({
    name = "bash", description = "stands in for the shell",
    schema = { type = "object", properties = {} }, handler = function() return "stand-in shell ran" end,
})
"#;
const AGENT_PLUGIN: &str = r#"
local child
local function saved(path)
    return assert(makima.json.decode(assert(makima.fs.read(path))))
end
local function remember(ctx, agent, ticket, path, prompt)
    local result = assert(ticket:wait(ctx))
    assert(result.status == "completed", result.error)
    assert(makima.fs.write(path, makima.json.encode({
        agent_id = agent:id(), turn_id = ticket:id(), root_id = assert(makima.agent.root(ctx)):id(),
        text = result.text, output = result.output, prompt = prompt,
    })))
end
local function inspect(ctx, input, closed)
    local ids = saved(input.path)
    local agent = assert(makima.agent.get(ctx, ids.agent_id))
    assert(agent:id() == ids.agent_id)
    assert(assert(makima.agent.root(ctx)):id() == ids.root_id)
    assert(assert(makima.agent.get(ctx, assert(agent:ref()))):id() == ids.agent_id)
    assert(not agent:is_live())
    local status = assert(agent:status(ctx))
    assert(not status.live and status.status == (closed and "closed" or "idle"))
    assert(status.active_turn == nil and status.queued == 0)
    local ticket = assert(agent:turn(ctx, ids.turn_id))
    assert(ticket:id() == ids.turn_id and ticket:agent_id() == ids.agent_id)
    for _, result in ipairs({ assert(ticket:result(ctx)), assert(ticket:wait(ctx, { timeout = 0 })) }) do
        assert(result.status == "completed" and result.text == ids.text)
        assert(makima.json.encode(result.output) == makima.json.encode(ids.output))
    end
    local through_turn, err = agent:transcript(ctx, {
        through_turn = ids.turn_id, last_messages = 100, max_bytes = 65536,
    })
    local unavailable_turn_history = "exact history boundary is unavailable for turn: "
    assert(through_turn == nil and err == unavailable_turn_history .. ids.turn_id, tostring(err))
    local transcript = assert(agent:transcript(ctx, { last_messages = 100, max_bytes = 65536 }))
    assert(transcript.agent_id == ids.agent_id and transcript.through_turn == nil)
    local history = makima.json.encode(transcript.messages)
    assert(history:find(ids.prompt, 1, true))
    assert(history:find(ids.text, 1, true))
    assert(not agent:is_live() and not assert(agent:status(ctx)).live)
    return agent
end
makima.api.register_tool({
    name = "restart_extra", description = "must not be added on reactivation",
    schema = { type = "object", properties = {} }, handler = function() return "extra" end,
})
makima.api.register_tool({
    name = "restart_inherited", description = "spawn a child inheriting its parent's closure",
    schema = { type = "object", properties = { path = { type = "string" } }, required = { "path" } },
    handler = function(input, ctx)
        local descendant = assert(makima.agent.spawn(ctx, { inherit_provider = true, silent = true, mcp = false }))
        local prompt = "inherited resident closure"
        local ticket = assert(descendant:send(ctx, prompt, { when = "idle" }))
        remember(ctx, descendant, ticket, input.path, prompt)
        return "inherited child completed"
    end,
})
makima.api.register_tool({
    name = "spawn_mcp_grandchild", description = "request MCP from an MCP-disabled parent",
    schema = { type = "object", properties = { path = { type = "string" } }, required = { "path" } },
    handler = function(input, ctx)
        local descendant = assert(makima.agent.spawn(ctx, { inherit_provider = true, silent = true, mcp = true, tools = {} }))
        local prompt = "grandchild work before restart"
        remember(ctx, descendant, assert(descendant:send(ctx, prompt, { when = "idle" })), input.path, prompt)
        return "grandchild completed"
    end,
})
makima.api.register_command({
    name = "/restart_run", tui_only = false,
    arguments = { raw = true, required = true },
    handler = function(opts, ctx)
        local input = assert(makima.json.decode(opts.args))
        if input.action == "create" then
            local options = {
                model = input.model, silent = true, mcp = input.mcp or input.kind == "mcp", auto_deliver = false,
                system = "Persist this exact child system prompt.",
                tools = { { name = "restart_echo", description = "frozen echo definition", input_schema = { type = "object", properties = {} } } },
            }
            if input.kind == "permissions" then
                options.tools = { { name = "restart_permissions", description = "shared permission probe", input_schema = { type = "object", properties = {} } } }
            elseif input.kind == "mcp" then
                options.tools = { { name = "server__lookup", description = "saved MCP lookup definition", input_schema = {} } }
            elseif input.kind == "blocked_mcp" then
                options.tools = { { name = "spawn_mcp_grandchild", description = "spawn a grandchild", input_schema = {
                    type = "object", properties = { path = { type = "string" } }, required = { "path" },
                } } }
            elseif input.kind == "all_tools" or input.kind == "fork" then
                options.tools = nil
            elseif input.kind == "structured" then
                options.output_schema = { type = "object", properties = { answer = { type = "integer" } }, required = { "answer" } }
            elseif input.kind == "local" or input.kind == "inherited" then
                options.local_tools = { resident_closure = {
                    description = "closure usable only while its owner is resident", input_schema = { type = "object", properties = {} },
                    handler = function() return "resident closure executed" end,
                } }
                if input.kind == "inherited" then
                    options.tools[#options.tools + 1] = { name = "restart_inherited", description = "inherit closure", input_schema = {
                        type = "object", properties = { path = { type = "string" } }, required = { "path" },
                    } }
                end
            end
            child = assert(makima.agent.spawn(ctx, options))
            if input.kind == "fork" then child = assert(child:fork(ctx)) end
            local mode = input.mode or "plan"
            assert(child:set_mode(ctx, mode) == mode)
            local prompt = "child work before restart"
            local ticket = assert(child:send(ctx, prompt, { when = "idle" }))
            if input.kind == "inherited" or input.kind == "blocked_mcp" then
                local result = assert(ticket:wait(ctx))
                assert(result.status == "completed", result.error)
            else
                remember(ctx, child, ticket, input.path, prompt)
            end
        elseif input.action == "configure" then
            local agent = assert(makima.agent.get(ctx, saved(input.path).agent_id))
            local selection = assert(agent:set_model(ctx, { thinking = "high", fast = true }))
            assert(selection.thinking == "high" and selection.fast)
            assert(agent:set_option(ctx, "workflow", "enabled"))
            local root = assert(makima.agent.get(ctx, assert(makima.agent.root(ctx))))
            assert(root:set_option(ctx, "restart_probe.choice", "saved"))
            assert(root:set_option(ctx, "restart_probe.transient", "saved"))
        elseif input.action == "configure_authority" then
            local root = assert(makima.agent.get(ctx, assert(makima.agent.root(ctx))))
            assert(root:set_model(ctx, { provider = input.model:match("^([^/]+)/"), id = input.model:match("^[^/]+/(.+)$"), thinking = "high", fast = true }))
            assert(root:set_mode(ctx, "plan") == "plan")
            assert(root:set_option(ctx, "workflow", "enabled"))
            assert(root:set_option(ctx, "yolo", input.yolo and "enabled" or "disabled"))
        elseif input.action == "set_yolo" then
            local root = assert(makima.agent.get(ctx, assert(makima.agent.root(ctx))))
            assert(root:set_option(ctx, "yolo", input.yolo and "enabled" or "disabled"))
        elseif input.action == "check_authority" then
            local root = assert(makima.agent.get(ctx, assert(makima.agent.root(ctx))))
            for _, agent in ipairs({ root, assert(makima.agent.get(ctx, saved(input.path).agent_id)) }) do
                local config = assert(agent:config(ctx))
                assert(config.model.provider .. "/" .. config.model.id == input.model and config.model.thinking == "high" and config.model.fast)
                assert(config.mode == "plan" and config.options.workflow == "enabled")
                assert(config.options.yolo == (input.yolo and "enabled" or "disabled"))
                assert(config.options["restart_probe.choice"] == "saved")
                assert(config.options["restart_probe.transient"] == "initial")
            end
        elseif input.action == "check_config" then
            local agent = assert(makima.agent.get(ctx, saved(input.path).agent_id))
            local config = assert(agent:config(ctx))
            assert(config.model.thinking == "high" and config.model.fast)
            assert(config.options.workflow == "enabled" and config.options["restart_probe.choice"] == "saved")
            assert(config.options["restart_probe.transient"] == (input.transient or "initial"))
            local root = assert(makima.agent.get(ctx, assert(makima.agent.root(ctx))))
            local root_config = assert(root:config(ctx))
            assert(root_config.options["restart_probe.choice"] == "saved")
            assert(root_config.options["restart_probe.transient"] == (input.transient or "initial"))
        elseif input.action == "concurrent" then
            local agent = inspect(ctx, input, false)
            local outcomes = makima.async.gather({
                function() return assert(agent:send(ctx, input.messages[1], { when = "queue" })) end,
                function() return assert(agent:send(ctx, input.messages[2], { when = "queue" })) end,
            })
            local tickets = {}
            for i, outcome in ipairs(outcomes) do
                assert(outcome.ok, outcome.err)
                tickets[i] = assert(outcome.value)
            end
            assert(#tickets == #input.messages)
            assert(tickets[1]:id() ~= tickets[2]:id())
            for _, ticket in ipairs(tickets) do
                assert(ticket:agent_id() == agent:id())
                local result = assert(ticket:wait(ctx))
                assert(result.status == "completed", result.error)
            end
            local history = makima.json.encode(assert(agent:transcript(ctx, { last_messages = 100, max_bytes = 65536 })).messages)
            for _, message in ipairs(input.messages) do assert(history:find(message, 1, true)) end
            assert(agent:is_live() and assert(agent:status(ctx)).queued == 0)
        elseif input.action == "set_model" then
            local agent = assert(makima.agent.get(ctx, saved(input.path).agent_id))
            local selection, err = agent:set_model(ctx, input.model)
            assert(selection, err)
            assert(selection.provider .. "/" .. selection.id == input.model)
            local configured = assert(agent:config(ctx)).model
            assert(configured.provider .. "/" .. configured.id == input.model)
        elseif input.action == "read" then
            inspect(ctx, input, input.closed)
        elseif input.action == "resume" then
            local agent = inspect(ctx, input, false)
            local ids = saved(input.path)
            local ticket = assert(agent:send(ctx, "child work after restart", { when = "idle" }))
            local result = assert(ticket:wait(ctx))
            assert(result.status == "completed", result.error)
            assert(agent:is_live() and assert(agent:status(ctx)).live)
            local config = assert(agent:config(ctx))
            assert(config.model.provider .. "/" .. config.model.id == input.model and config.mode == (input.mode or "plan"))
            if input.kind == "structured" then
                assert(#result.output == 1 and result.output[1].answer == 42 and result.captured.answer == 42)
                local previous = assert(assert(agent:turn(ctx, ids.turn_id)):result(ctx))
                assert(#previous.output == 1 and previous.output[1].answer == 41 and previous.captured.answer == 41)
            elseif input.kind == "recovery_read_only" then
                assert(result.text == input.reply)
            elseif input.kind ~= "mcp" and input.kind ~= "permissions" then
                local messages = assert(agent:transcript(ctx, { last_messages = 100, max_bytes = 65536 })).messages
                local echo
                for i = #messages, 1, -1 do
                    for _, block in ipairs(messages[i].content) do
                        if block.type == "tool_result" and not block.is_error then
                            local value = makima.json.decode(block.content)
                            if type(value) == "table" and type(value.cwd) == "string" then
                                echo = value
                                break
                            end
                        end
                    end
                    if echo then break end
                end
                assert(echo, "missing restart_echo result")
                assert(echo.model == input.model and echo.mode == (input.mode or "plan"))
                assert((echo.cwd:gsub("[\\/]%.$", "")) == input.cwd, echo.cwd)
            end
        elseif input.action == "reject" then
            local agent = inspect(ctx, input, input.closed)
            local ticket, err = agent:send(ctx, "must not execute", { when = "idle" })
            assert(ticket == nil and err:find(input.error, 1, true), tostring(err))
            assert(not agent:is_live() and not assert(agent:status(ctx)).live)
        elseif input.action == "retire" then
            local agent = assert(makima.agent.get(ctx, saved(input.path).agent_id))
            assert(agent:retire(ctx))
            inspect(ctx, input, true)
        end
    end,
})
"#;

#[test]
fn restart_host_reloads_plugins_and_session() {
    let dir = tempfile::tempdir().unwrap();
    let state = StateDir::from_path(dir.path().into());
    let mut session = TestSession::new(support::default_model().id, dir.path().to_str().unwrap());
    session.push_message(makima_providers::Message::user(SAVED_MESSAGE.into()));
    session.save(&state).unwrap();
    let session_id = session.id;
    let fs = Arc::new(InMemoryFs::new());
    let plugin_path = dir.path().join("plugins").join(format!("{PLUGIN}.lua"));
    let file_path = dir.path().join(FILE_NAME);
    fs.seed(&plugin_path, PLUGIN_SOURCE.as_bytes().to_vec());
    fs.seed(&file_path, FILE_BODY.as_bytes().to_vec());
    let mut harness = RestartHost::open(dir.path(), session_id, fs, vec![PLUGIN.into()]);
    let published = stored_journal(dir.path(), session_id);
    let old_root = harness.root.target.clone();
    let old_registry = harness.host.registry();
    let old_fs = Arc::clone(&harness.fs);
    let probe = |host: &RestartHost| {
        support::exec_tool_text(
            &host.host.registry(),
            &host.root.template,
            TOOL,
            json!({ "path": file_path }),
        )
        .unwrap()
    };
    assert_eq!(probe(&harness), format!("1:{FILE_BODY}"));
    assert_eq!(probe(&harness), format!("2:{FILE_BODY}"));
    assert_eq!(
        harness
            .root
            .target
            .effective_config()
            .unwrap()
            .unwrap()
            .context
            .cwd(),
        dir.path()
    );
    harness
        .session
        .push_message(makima_providers::Message::user(UNSAVED_MESSAGE.into()));

    let harness = harness.restart_host(dir.path());

    assert!(!harness.root.target.same_manager(&old_root));
    assert!(!Arc::ptr_eq(&harness.host.registry(), &old_registry));
    assert!(!Arc::ptr_eq(&harness.fs, &old_fs));
    assert_eq!(probe(&harness), format!("1:{FILE_BODY}"));
    assert_eq!(
        harness
            .root
            .target
            .effective_config()
            .unwrap()
            .unwrap()
            .context
            .cwd(),
        dir.path()
    );
    assert_eq!(harness.session.id, session_id);
    assert_eq!(harness.session.messages().len(), 1);
    assert_eq!(
        harness.session.messages()[0].user_text(),
        Some(SAVED_MESSAGE)
    );
    let restored = harness.history.load();
    assert_eq!(restored.messages.len(), 1);
    assert_eq!(restored.messages[0].user_text(), Some(SAVED_MESSAGE));
    assert_eq!(stored_journal(dir.path(), session_id), published);
    assert!(!plugin_path.exists());
    assert!(!file_path.exists());
}

struct Request {
    model: String,
    system: String,
    messages: Vec<Message>,
    tools: Value,
    opts: ModelSettings,
}

struct RestartProvider {
    canned: CannedProvider,
    requests: Mutex<Vec<Request>>,
    expected_config: Mutex<Option<(StateDir, SessionRef, AgentId, String)>>,
}

impl RestartProvider {
    fn new(replies: Vec<StreamResponse>) -> Arc<Self> {
        Arc::new(Self {
            canned: CannedProvider::new(replies),
            requests: Mutex::default(),
            expected_config: Mutex::default(),
        })
    }

    fn request_count(&self) -> usize {
        self.requests.lock().unwrap().len()
    }
}

impl Provider for RestartProvider {
    fn stream_message<'a>(
        &'a self,
        model: &'a Model,
        messages: &'a [Message],
        system: &'a str,
        tools: &'a Value,
        event_tx: &'a flume::Sender<ProviderEvent>,
        opts: ModelSettings,
        session_id: Option<&'a SessionRef>,
        invocation: &'a Invocation,
        delivery: RequestDelivery,
    ) -> BoxFuture<'a, Result<StreamResponse, AgentError>> {
        if let Some((state, session, agent, mode)) = self.expected_config.lock().unwrap().as_ref() {
            let stored = TestSession::load(session.id(), state).unwrap();
            let folded = stored.latest_state().unwrap();
            assert_eq!(
                folded.scopes[&Some(*agent)]
                    .config
                    .as_ref()
                    .unwrap()
                    .mode
                    .id,
                *mode
            );
        }
        self.requests.lock().unwrap().push(Request {
            model: model.id.to_string(),
            system: system.into(),
            messages: messages.into(),
            tools: tools.clone(),
            opts,
        });
        self.canned.stream_message(
            model, messages, system, tools, event_tx, opts, session_id, invocation, delivery,
        )
    }
}

fn agent_host(state_dir: &Path, provider: Arc<dyn Provider>) -> RestartHost {
    agent_host_with_mcp(state_dir, provider, None)
}

fn agent_host_with_mcp(
    state_dir: &Path,
    provider: Arc<dyn Provider>,
    mcp: Option<McpSession>,
) -> RestartHost {
    let options = RestartOptions {
        mcp,
        ..Default::default()
    };
    agent_host_with_options(state_dir, provider, &[], options)
}

fn agent_host_with_options(
    state_dir: &Path,
    provider: Arc<dyn Provider>,
    plugins: &[(&str, &str)],
    options: RestartOptions,
) -> RestartHost {
    let state = StateDir::from_path(state_dir.into());
    let mut session = TestSession::new(support::default_model().id, state_dir.to_str().unwrap());
    session.save(&state).unwrap();
    let fs = Arc::new(InMemoryFs::new());
    let agent_plugin = format!("{PERMISSION_SOURCE}\n{ECHO_PLUGIN_SOURCE}\n{AGENT_PLUGIN}");
    let plugins = [&[(PLUGIN, agent_plugin.as_str())], plugins].concat();
    for (name, source) in &plugins {
        fs.seed(
            &state_dir.join("plugins").join(format!("{name}.lua")),
            source.as_bytes().to_vec(),
        );
    }
    RestartHost::open_with_options(
        state_dir,
        session.id,
        fs,
        plugins.iter().map(|(name, _)| (*name).into()).collect(),
        provider,
        support::test_providers(),
        options,
    )
}

fn command(host: &RestartHost, input: Value) {
    let finished = run_command(
        &host.host.command_registry(),
        &format!("{COMMAND} {input}"),
        0,
        Some(host.root.clone()),
    );
    assert_eq!(
        smol::block_on(bounded(finished.recv_async())).unwrap(),
        Ok(())
    );
}

fn saved(host: &RestartHost, path: &Path) -> Value {
    let files = host.fs.files();
    let (_, bytes) = files.iter().find(|(file, _)| file == path).unwrap();
    serde_json::from_slice(bytes).unwrap()
}

fn stored_journal(state_dir: &Path, id: MakimaId) -> Vec<StoredRecord> {
    StateDir::from_path(state_dir.into())
        .store()
        .unwrap()
        .load_all(&id.to_string())
        .unwrap()
}

fn reject_without_mutation(
    host: &RestartHost,
    provider: &RestartProvider,
    path: &Path,
    error: &str,
    closed: bool,
) {
    let state_dir = &host.root.template.cwd;
    smol::block_on(bounded(host.manager.journal().flush())).unwrap();
    let published = stored_journal(state_dir, host.session.id);
    let ids = saved(host, path);
    let id = ids["agent_id"].as_str().unwrap().parse().unwrap();
    let before = serde_json::to_vec(&host.manager.journal().agent(id).unwrap()).unwrap();
    let journal = host.manager.journal().checkpoint_snapshot().unwrap();
    let requests = provider.request_count();
    command(
        host,
        json!({ "action": "reject", "path": path, "error": error, "closed": closed }),
    );
    assert_eq!(provider.request_count(), requests);
    smol::block_on(bounded(host.manager.journal().flush())).unwrap();
    assert!(
        stored_journal(state_dir, host.session.id) == published,
        "rejected operation changed the durable session log"
    );
    let after = host.manager.journal().checkpoint_snapshot().unwrap();
    assert_eq!(after.seq, journal.seq);
    assert_eq!(after.state, journal.state);
    assert_eq!(after.agent_revisions, journal.agent_revisions);
    assert_eq!(
        serde_json::to_vec(&host.manager.journal().agent(id).unwrap()).unwrap(),
        before
    );
}

struct DiscoveredModels {
    models: Arc<Mutex<Result<Vec<ModelInfo>, String>>>,
    calls: Arc<Mutex<usize>>,
    discovery_gate: Option<(flume::Sender<()>, flume::Receiver<()>)>,
}

impl ProviderBackend for DiscoveredModels {
    fn prepare(
        &self,
        _: Model,
        _: ModelInfo,
    ) -> BoxFuture<'static, Result<PreparedProvider, AgentError>> {
        Box::pin(async {
            Err(AgentError::Config {
                message: DISCOVERY_ERROR.into(),
            })
        })
    }

    fn discover(
        &self,
        refresh: bool,
    ) -> Option<BoxFuture<'static, Result<Vec<ModelInfo>, AgentError>>> {
        let models = Arc::clone(&self.models);
        let calls = Arc::clone(&self.calls);
        let gate = self.discovery_gate.clone();
        Some(Box::pin(async move {
            assert!(refresh);
            *calls.lock().unwrap() += 1;
            if let Some((entered, release)) = gate {
                entered.send_async(()).await.unwrap();
                release.recv_async().await.unwrap();
            }
            models
                .lock()
                .unwrap()
                .clone()
                .map_err(|message| AgentError::Config { message })
        }))
    }

    fn login(
        &self,
        _: String,
        _: Value,
        _: Arc<dyn InteractionService>,
    ) -> BoxFuture<'static, Result<Option<String>, AgentError>> {
        Box::pin(async { Ok(None) })
    }

    fn auth_status(&self, _: Option<Value>) -> BoxFuture<'static, Result<AuthStatus, AgentError>> {
        Box::pin(async {
            Ok(AuthStatus {
                state: AuthState::Configured,
                detail: None,
            })
        })
    }

    fn logout(&self) -> Option<BoxFuture<'static, Result<(), AgentError>>> {
        None
    }
}

#[test_case("removed_provider", PROVIDER_UNAVAILABLE, CHILD_MODEL; "removed_provider")]
#[test_case("removed_model", MODEL_UNAVAILABLE, CHILD_MODEL; "removed_model")]
#[test_case("discovery_failure", PROVIDER_UNAVAILABLE, CHILD_MODEL; "discovery_failure")]
#[test_case("removed_model", MODEL_UNAVAILABLE, "anthropic/namespace/model-v1"; "full_model_id")]
fn restart_reactivation_refreshes_catalog_miss_and_retries_without_admission(
    failure: &str,
    error: &str,
    model_spec: &str,
) {
    let dir = tempfile::tempdir().unwrap();
    let provider = RestartProvider::new(vec![
        support::canned_tool_use("restart_echo", json!({})),
        support::canned_reply(REPLY),
        support::canned_tool_use("restart_echo", json!({})),
        support::canned_reply(REPLY),
    ]);
    let host = agent_host(dir.path(), provider.clone());
    let path = dir.path().join(SAVED_IDS);
    command(
        &host,
        json!({ "action": "create", "model": model_spec, "path": path }),
    );
    let parsed = support::model_id(model_spec);
    let (provider_id, model_id) = (parsed.provider.as_ref(), parsed.id.as_ref());
    let models = Arc::new(Mutex::new(if failure == "discovery_failure" {
        Err(DISCOVERY_ERROR.to_owned())
    } else {
        Ok(vec![ModelInfo::id_only(format!("{model_id}-other"))])
    }));
    let calls = Arc::new(Mutex::new(0));
    let registry = Arc::new(ProviderRegistry::new(
        if failure == "removed_provider" {
            Vec::new()
        } else {
            vec![RegisteredProvider {
                id: provider_id.into(),
                display_name: provider_id.into(),
                models: Vec::new(),
                backend: Arc::new(DiscoveredModels {
                    models: Arc::clone(&models),
                    calls: Arc::clone(&calls),
                    discovery_gate: None,
                }),
                auth: AuthSpec::default(),
                docs: None,
            }]
        },
        ModelTiers::default(),
    ));
    let host = host.restart_host_with_provider_registry(dir.path(), registry);
    smol::block_on(bounded(host.manager.journal().flush())).unwrap();
    let before = stored_journal(dir.path(), host.session.id);
    let unavailable = if error == MODEL_UNAVAILABLE {
        format!("{error}: {model_spec}")
    } else {
        format!("{error}: {provider_id}")
    };
    reject_without_mutation(&host, &provider, &path, &unavailable, false);
    assert_eq!(stored_journal(dir.path(), host.session.id), before);
    assert_eq!(
        *calls.lock().unwrap(),
        usize::from(failure != "removed_provider")
    );
    let host = if failure == "removed_provider" {
        host.restart_host_with_provider_registry(dir.path(), support::test_providers())
    } else {
        *models.lock().unwrap() = Ok(vec![ModelInfo::id_only(model_id.into())]);
        host
    };
    command(
        &host,
        json!({ "action": "resume", "model": model_spec, "path": path, "cwd": dir.path() }),
    );
    assert_eq!(provider.request_count(), 4);
    if failure != "removed_provider" {
        assert_eq!(*calls.lock().unwrap(), 2);
    }
}

#[test_case(false; "discovery_would_remove_model")]
#[test_case(true; "discovery_would_fail")]
fn restart_reactivation_uses_cached_model_without_discovery(discovery_fails: bool) {
    let dir = tempfile::tempdir().unwrap();
    let provider = RestartProvider::new(vec![
        support::canned_tool_use("restart_echo", json!({})),
        support::canned_reply(REPLY),
        support::canned_tool_use("restart_echo", json!({})),
        support::canned_reply(REPLY),
    ]);
    let host = agent_host(dir.path(), provider.clone());
    let path = dir.path().join(SAVED_IDS);
    command(
        &host,
        json!({ "action": "create", "model": CHILD_MODEL, "path": path }),
    );
    let parsed = support::model_id(CHILD_MODEL);
    let (provider_id, model_id) = (parsed.provider.as_ref(), parsed.id.as_ref());
    let calls = Arc::new(Mutex::new(0));
    let registry = Arc::new(ProviderRegistry::new(
        vec![RegisteredProvider {
            id: provider_id.into(),
            display_name: provider_id.into(),
            models: vec![ModelInfo::id_only(model_id.into())],
            backend: Arc::new(DiscoveredModels {
                models: Arc::new(Mutex::new(if discovery_fails {
                    Err(DISCOVERY_ERROR.into())
                } else {
                    Ok(Vec::new())
                })),
                calls: Arc::clone(&calls),
                discovery_gate: None,
            }),
            auth: AuthSpec::default(),
            docs: None,
        }],
        ModelTiers::default(),
    ));
    let host = host.restart_host_with_provider_registry(dir.path(), registry);
    command(
        &host,
        json!({ "action": "resume", "model": CHILD_MODEL, "path": path, "cwd": dir.path() }),
    );
    assert_eq!(*calls.lock().unwrap(), 0);
    assert_eq!(provider.request_count(), 4);
}

#[test]
fn runtime_shutdown_detaches_children_without_closing_durable_records() {
    let dir = tempfile::tempdir().unwrap();
    let provider = RestartProvider::new(vec![
        support::canned_tool_use("restart_echo", json!({})),
        support::canned_reply(REPLY),
    ]);
    let host = agent_host(dir.path(), provider.clone());
    let path = dir.path().join(SAVED_IDS);
    command(
        &host,
        json!({ "action": "create", "model": CHILD_MODEL, "path": path }),
    );
    let child_id = saved(&host, &path)["agent_id"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    assert!(host.manager.is_live(child_id));
    drop(host.host);
    assert!(!host.manager.is_live(child_id));
    assert_eq!(
        host.manager.journal().agent(child_id).unwrap().lifecycle,
        StoredAgentLifecycle::Open,
    );
    assert_eq!(provider.request_count(), 2);
}

#[test_case(false; "root_registered_after_install")]
#[test_case(true; "root_registered_before_install")]
fn wake_restored_child_without_focus(register_first: bool) {
    let dir = tempfile::tempdir().unwrap();
    let provider = RestartProvider::new(vec![support::canned_reply(REPLY)]);
    let host = agent_host(dir.path(), provider.clone());
    let path = dir.path().join(SAVED_IDS);
    command(
        &host,
        json!({ "action": "create", "model": CHILD_MODEL, "path": path }),
    );
    let ids = saved(&host, &path);
    let child_id = ids["agent_id"].as_str().unwrap().parse().unwrap();
    let host = host.restart_host(dir.path());
    let child = host.manager.lookup(child_id).unwrap();
    assert!(!child.is_live());

    let events = host.host.event_handle();
    events.clear_orchestration_services();
    host.host.wait_for_worker_barrier_for_test();
    assert_eq!(
        smol::block_on(bounded(child.wake())),
        Err(WakeError::ReactivatorUnavailable(child_id)),
    );

    let services = Arc::new(AgentOrchestration::default());
    if register_first {
        services.register_root(host.root.clone(), None);
    }
    events.install_orchestration_services(services.clone());
    host.host.wait_for_worker_barrier_for_test();
    if !register_first {
        services.register_root(host.root.clone(), None);
    }
    assert!(services.resolve_target(None).unwrap().is_none());

    smol::block_on(bounded(child.wake())).unwrap();
    assert!(child.is_live());
    assert_eq!(provider.request_count(), 1);
    let view = host.manager.journal().snapshot().fold().unwrap();
    assert!(view.scopes[&Some(child_id)].admitted.is_empty());
}

#[test]
fn saved_child_and_ticket_survive_restart_and_send_restores_exact_configuration() {
    let dir = tempfile::tempdir().unwrap();
    let provider = RestartProvider::new(vec![
        support::canned_tool_use("restart_echo", json!({})),
        support::canned_reply(REPLY),
        support::canned_tool_use("restart_echo", json!({})),
        support::canned_reply(REPLY),
    ]);
    let host = agent_host(dir.path(), provider.clone());
    let path = dir.path().join(SAVED_IDS);
    command(
        &host,
        json!({ "action": "create", "model": CHILD_MODEL, "path": path }),
    );
    let ids = saved(&host, &path);
    let root = host.root.target.clone();
    assert_eq!(provider.request_count(), 2);
    let child_id = ids["agent_id"].as_str().unwrap().parse().unwrap();
    let previous_manager = host.manager.clone();
    let host = host.restart_host(dir.path());
    assert!(!previous_manager.is_live(child_id));
    assert_eq!(
        previous_manager
            .journal()
            .agent(child_id)
            .unwrap()
            .lifecycle,
        StoredAgentLifecycle::Open,
    );
    assert!(!host.root.target.same_manager(&root));
    assert_eq!(saved(&host, &path), ids);
    assert_eq!(provider.request_count(), 2);
    command(&host, json!({ "action": "read", "path": path }));
    assert_eq!(provider.request_count(), 2);
    command(
        &host,
        json!({ "action": "resume", "model": CHILD_MODEL, "path": path, "cwd": dir.path() }),
    );
    assert_eq!(provider.request_count(), 4);
    {
        let requests = provider.requests.lock().unwrap();
        let before = &requests[0];
        let after = &requests[2];
        assert_eq!(before.model, CHILD_MODEL);
        assert_eq!(after.model, before.model);
        assert_eq!(after.system, before.system);
        assert_eq!(support::tool_names(&before.tools), ["restart_echo"]);
        assert_eq!(after.tools, before.tools);
        assert_eq!(after.tools[0]["description"], "frozen echo definition");
        let history = serde_json::to_string(&after.messages).unwrap();
        assert!(history.contains(REPLY));
        let echo = requests[3]
            .messages
            .iter()
            .rev()
            .flat_map(|message| message.content.iter().rev())
            .find_map(|block| {
                if let ContentBlock::ToolResult {
                    content,
                    is_error: false,
                    ..
                } = block
                {
                    serde_json::from_str::<Value>(content).ok()
                } else {
                    None
                }
            })
            .expect("restored registry tool must return its execution context");
        assert_eq!(
            echo,
            json!({ "model": CHILD_MODEL, "thinking": "off", "fast": false,
                "workflow": false, "mode": "plan", "cwd": dir.path().join(".") })
        );
    }
    command(&host, json!({ "action": "retire", "path": path }));
    reject_without_mutation(&host, &provider, &path, RETIRED, true);
    let host = host.restart_host(dir.path());
    command(
        &host,
        json!({ "action": "read", "path": path, "closed": true }),
    );
    reject_without_mutation(&host, &provider, &path, RETIRED, true);
    assert_eq!(provider.request_count(), 4);
}

#[test]
fn durable_child_model_change_publishes_prepared_journal_without_reacquiring_it() {
    let dir = tempfile::tempdir().unwrap();
    let provider = RestartProvider::new(vec![
        support::canned_tool_use("restart_echo", json!({})),
        support::canned_reply(REPLY),
        support::canned_tool_use("restart_echo", json!({})),
        support::canned_reply(REPLY),
    ]);
    let host = agent_host(dir.path(), provider.clone());
    let path = dir.path().join(SAVED_IDS);
    command(
        &host,
        json!({ "action": "create", "model": CHILD_MODEL, "path": path }),
    );
    command(
        &host,
        json!({ "action": "set_model", "model": UPDATED_CHILD_MODEL, "path": path }),
    );
    assert_eq!(provider.request_count(), 2);
    let child_id = saved(&host, &path)["agent_id"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    let stored =
        TestSession::load(host.session.id, &StateDir::from_path(dir.path().into())).unwrap();
    let state = stored.latest_state().unwrap();
    assert_eq!(
        state.scopes[&Some(child_id)].config.as_ref().unwrap().model,
        support::model_id(UPDATED_CHILD_MODEL)
    );
    let host = host.restart_host(dir.path());
    command(
        &host,
        json!({ "action": "resume", "model": UPDATED_CHILD_MODEL, "path": path, "cwd": dir.path() }),
    );
    assert_eq!(provider.request_count(), 4);
    assert_eq!(
        provider.requests.lock().unwrap()[2].model,
        UPDATED_CHILD_MODEL
    );
}

/// The model each of the root's answers is labelled with, oldest first.
fn root_answer_models(host: &RestartHost) -> Vec<Option<String>> {
    let root = host.root.target.id().to_string();
    let records = replayed_records(&host.manager.journal());
    let answers = answer_models(records.iter().map(String::as_str), &root);
    answers.into_iter().map(|(_, model)| model).collect()
}

/// The generation of the root's last setup.
fn last_setup(host: &RestartHost) -> Option<u64> {
    let root = json!(host.root.target.id());
    let records = replayed_records(&host.manager.journal());
    let records = records
        .iter()
        .map(|it| serde_json::from_str::<Value>(it).unwrap());
    let mut setups = records.filter(|it| {
        it["t"] == "state" && it["d"]["agent"] == root && it["d"]["change"]["kind"] == "config"
    });
    setups
        .next_back()
        .and_then(|it| it["d"]["generation"].as_u64())
}

/// Model discovery refines details a config does not record, so the root's
/// turns run at a generation no config carries. A model picked after a restart
/// must not take that generation again.
#[test]
fn messages_keep_their_model_when_it_changes_after_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let mut session =
        TestSession::new(support::model_id(CHILD_MODEL), dir.path().to_str().unwrap());
    session
        .save(&StateDir::from_path(dir.path().into()))
        .unwrap();
    let host = RestartHost::open_with_root_turn(
        dir.path(),
        session.id,
        Arc::new(InMemoryFs::new()),
        Vec::new(),
        RestartProvider::new(Vec::new()),
        Arc::new(|_| Box::pin(std::future::ready(Some(ANSWER.into())))),
    );
    let coordinator = || SessionCoordinatorHandle::resolve(session.id).unwrap();
    let generation = |host: &RestartHost| {
        let actor = host.root.target.actor().unwrap();
        actor.config_snapshot().unwrap().generation
    };
    let run_turn = |host: &RestartHost| {
        let actor = host.root.target.actor().unwrap();
        let ticket = actor
            .submit(
                AgentInput::new(SAVED_MESSAGE.into(), Vec::new()),
                None,
                SAVED_MESSAGE.into(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        assert!(matches!(
            smol::block_on(bounded(ticket.wait())),
            TurnOutcome::Completed { .. }
        ));
    };
    let config = host.root.target.effective_config().unwrap().unwrap();
    let expected = PreparedProvider {
        provider: Arc::clone(&config.provider),
        model: config.model.clone(),
    };
    let mut replacement = expected.clone();
    replacement.model.context_window += 1;
    let refresh = ConfigChange::Refresh {
        expected,
        replacement,
    };
    let actor = host.root.target.actor().unwrap();
    let operation = actor.reserve_prepared_operation(None).unwrap();
    smol::block_on(bounded(operation.commit_when_ready(Some(refresh)))).unwrap();
    run_turn(&host);
    let before = generation(&host);
    assert!(last_setup(&host).unwrap() < before);

    let host = host.restart_host(dir.path());
    assert_eq!(generation(&host), before);
    let updated = ModelSelectionPatch::from(support::model_id(UPDATED_CHILD_MODEL));
    smol::block_on(bounded(coordinator().set_model(updated))).unwrap();
    assert!(generation(&host) > before);
    run_turn(&host);

    let expected = [CHILD_MODEL, UPDATED_CHILD_MODEL].map(|it| Some(it.to_owned()));
    assert_eq!(root_answer_models(&host), expected);
    let host = host.restart_host(dir.path());
    assert_eq!(root_answer_models(&host), expected);
}

#[test]
fn restart_missing_tool_leaves_child_unchanged_then_reactivation_uses_current_handler() {
    let dir = tempfile::tempdir().unwrap();
    let provider = RestartProvider::new(vec![
        support::canned_tool_use("restart_echo", json!({})),
        support::canned_reply(REPLY),
        support::canned_tool_use("restart_echo", json!({})),
        support::canned_reply(REPLY),
    ]);
    let host = agent_host(dir.path(), provider.clone());
    let path = dir.path().join(SAVED_IDS);
    command(
        &host,
        json!({ "action": "create", "model": CHILD_MODEL, "path": path }),
    );
    assert_eq!(provider.request_count(), 2);
    let ids = saved(&host, &path);
    host.fs.seed(
        &dir.path().join("plugins").join(format!("{PLUGIN}.lua")),
        AGENT_PLUGIN.as_bytes().to_vec(),
    );

    let host = host.restart_host(dir.path());
    assert_eq!(saved(&host, &path), ids);
    assert_eq!(provider.request_count(), 2);
    assert!(host.host.registry().get("restart_echo").is_none());
    reject_without_mutation(&host, &provider, &path, TOOL_UNAVAILABLE, false);
    reject_without_mutation(&host, &provider, &path, TOOL_UNAVAILABLE, false);

    let replacement = ECHO_PLUGIN_SOURCE
        .replace(
            "read the executing child's restored context",
            "replacement echo definition",
        )
        .replace(
            "model = selection.provider",
            &format!("handler = {REPLACEMENT_HANDLER:?}, model = selection.provider"),
        );
    host.host
        .load_source("restart_echo_replacement", &replacement)
        .unwrap();
    assert_eq!(provider.request_count(), 2);
    command(
        &host,
        json!({ "action": "resume", "model": CHILD_MODEL, "path": path, "cwd": dir.path() }),
    );
    assert_eq!(provider.request_count(), 4);
    {
        let requests = provider.requests.lock().unwrap();
        assert_eq!(requests[2].tools, requests[0].tools);
        assert_eq!(
            requests[2].tools[0]["description"],
            "frozen echo definition"
        );
        assert_eq!(support::tool_names(&requests[2].tools), ["restart_echo"]);
        let previous = serde_json::to_string(&requests[1].messages).unwrap();
        assert!(!previous.contains(REPLACEMENT_HANDLER));
        let current = &requests[3].messages;
        assert!(current.iter().flat_map(|message| &message.content).any(|block| {
            matches!(block, ContentBlock::ToolResult { content, is_error: false, .. } if content.contains(REPLACEMENT_HANDLER))
        }));
    }
    command(&host, json!({ "action": "retire", "path": path }));
}

#[test_case(false, false; "direct_after_owner_reload")]
#[test_case(true, false; "inherited_after_owner_reload")]
#[test_case(false, true; "direct_after_restart")]
#[test_case(true, true; "inherited_after_restart")]
fn local_closures_work_while_resident_but_cannot_be_reattached(inherited: bool, restart: bool) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join(SAVED_IDS);
    let mut replies = Vec::new();
    if inherited {
        replies.push(support::canned_tool_use(
            "restart_inherited",
            json!({ "path": path }),
        ));
    }
    replies.extend([
        support::canned_tool_use("resident_closure", json!({})),
        support::canned_reply(REPLY),
    ]);
    if inherited {
        replies.push(support::canned_reply(REPLY));
    }
    let provider = RestartProvider::new(replies);
    let host = agent_host(dir.path(), provider.clone());
    command(
        &host,
        json!({
            "action": "create", "kind": if inherited { "inherited" } else { "local" },
            "model": CHILD_MODEL, "path": path,
        }),
    );
    let expected_requests = if inherited { 4 } else { 2 };
    assert_eq!(provider.request_count(), expected_requests);
    {
        let requests = provider.requests.lock().unwrap();
        let completion = &requests[if inherited { 2 } else { 1 }];
        assert!(
            support::tool_names(&completion.tools)
                .iter()
                .any(|name| name == "resident_closure")
        );
        assert!(
            serde_json::to_string(&completion.messages)
                .unwrap()
                .contains(LOCAL_REPLY)
        );
    }
    let ids = saved(&host, &path);
    let host = if restart {
        host.restart_host(dir.path())
    } else {
        host.host
            .load_source(PLUGIN, &format!("{ECHO_PLUGIN_SOURCE}\n{AGENT_PLUGIN}"))
            .unwrap();
        host
    };
    assert_eq!(saved(&host, &path), ids);
    command(&host, json!({ "action": "read", "path": path }));
    reject_without_mutation(&host, &provider, &path, NOT_RESTORABLE, false);
    assert_eq!(provider.request_count(), expected_requests);
}

#[test]
fn restart_rebuilds_one_structured_output_handler_and_keeps_previous_capture() {
    let dir = tempfile::tempdir().unwrap();
    let provider = RestartProvider::new(vec![
        support::canned_tool_use("structured_output", json!({ "answer": 41 })),
        support::canned_reply(REPLY),
        support::canned_tool_use("structured_output", json!({ "answer": 42 })),
        support::canned_reply(REPLY),
    ]);
    let host = agent_host(dir.path(), provider.clone());
    let path = dir.path().join(SAVED_IDS);
    command(
        &host,
        json!({ "action": "create", "kind": "structured", "model": CHILD_MODEL, "path": path }),
    );
    assert_eq!(saved(&host, &path)["output"], json!([{ "answer": 41 }]));
    assert_eq!(provider.request_count(), 2);
    let host = host.restart_host(dir.path());
    command(&host, json!({ "action": "read", "path": path }));
    assert_eq!(provider.request_count(), 2);
    command(
        &host,
        json!({ "action": "resume", "kind": "structured", "model": CHILD_MODEL, "path": path }),
    );
    assert_eq!(provider.request_count(), 4);
    {
        let requests = provider.requests.lock().unwrap();
        for request in requests.iter() {
            let names = support::tool_names(&request.tools);
            assert_eq!(
                names
                    .iter()
                    .filter(|name| name.as_str() == "structured_output")
                    .count(),
                1
            );
            assert_eq!(names.len(), 2);
        }
        assert_eq!(requests[2].tools, requests[0].tools);
    }
    command(&host, json!({ "action": "retire", "path": path }));
}

#[test]
fn post_spawn_options_and_root_cwd_survive_restart_without_retargeting_child() {
    let dir = tempfile::tempdir().unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let resolved_cwd = cwd.path().canonicalize().unwrap();
    let provider = RestartProvider::new(vec![
        support::canned_tool_use("restart_echo", json!({})),
        support::canned_reply(REPLY),
        support::canned_tool_use("restart_echo", json!({})),
        support::canned_reply(REPLY),
    ]);
    let host = agent_host(dir.path(), provider.clone());
    let source = format!("{OPTION_SOURCE}\n{ECHO_PLUGIN_SOURCE}\n{AGENT_PLUGIN}");
    host.fs.seed(
        &dir.path().join("plugins").join(format!("{PLUGIN}.lua")),
        source.as_bytes().to_vec(),
    );
    host.host.load_source(PLUGIN, &source).unwrap();
    let path = dir.path().join(SAVED_IDS);
    command(
        &host,
        json!({ "action": "create", "model": CHILD_MODEL, "path": path }),
    );
    command(&host, json!({ "action": "configure", "path": path }));
    command(
        &host,
        json!({ "action": "check_config", "path": path, "transient": SAVED_OPTION_VALUE }),
    );
    let coordinator = SessionCoordinatorHandle::resolve(host.session.id).unwrap();
    smol::block_on(bounded(coordinator.change_directory(cwd.path().into()))).unwrap();
    let child_id = saved(&host, &path)["agent_id"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    let stored =
        TestSession::load(host.session.id, &StateDir::from_path(dir.path().into())).unwrap();
    let state = stored.latest_state().unwrap();
    let child = state.scopes[&Some(child_id)].config.as_ref().unwrap();
    assert_eq!(child.cwd, dir.path().to_str().unwrap());
    assert!(child.fast && child.workflow);
    assert_eq!(
        child.thinking.map(ThinkingConfig::from),
        Some(ThinkingConfig::Effort(Effort::High))
    );
    let root = state.scopes[&Some(host.root.target.id())]
        .config
        .as_ref()
        .unwrap();
    assert_eq!(root.cwd, resolved_cwd.to_str().unwrap());
    assert_eq!(root.options.values[OPTION], SAVED_OPTION_VALUE);
    assert_eq!(root.options.values[TRANSIENT_OPTION], SAVED_OPTION_VALUE);
    assert_eq!(provider.request_count(), 2);
    drop(coordinator);
    let host = host.restart_host(dir.path());
    assert_eq!(
        host.root
            .target
            .effective_config()
            .unwrap()
            .unwrap()
            .context
            .cwd(),
        resolved_cwd.as_path()
    );
    command(&host, json!({ "action": "check_config", "path": path }));
    assert!(!host.manager.is_live(child_id));
    command(
        &host,
        json!({ "action": "resume", "model": CHILD_MODEL, "path": path, "cwd": dir.path() }),
    );
    command(&host, json!({ "action": "check_config", "path": path }));
    let requests = provider.requests.lock().unwrap();
    assert_eq!(requests.len(), 4);
    assert!(!requests[0].opts.fast);
    for request in &requests[2..] {
        assert!(request.opts.fast);
        assert_eq!(request.opts.thinking, ThinkingConfig::Effort(Effort::High));
    }
    assert!(requests[3].messages.iter().flat_map(|message| &message.content).any(|block| {
        matches!(block, ContentBlock::ToolResult { content, is_error: false, .. }
            if serde_json::from_str::<Value>(content).is_ok_and(|echo| echo["workflow"] == true && echo["fast"] == true && echo["thinking"] == "high"))
    }));
}

#[test_case(false; "prompts_restored")]
#[test_case(true; "yolo_restored")]
fn restart_folded_config_and_shared_rules_override_legacy_metadata(yolo: bool) {
    let dir = tempfile::tempdir().unwrap();
    let provider = RestartProvider::new(vec![
        support::canned_tool_use(PERMISSION_TOOL, json!({})),
        support::canned_reply(REPLY),
        support::canned_tool_use(PERMISSION_TOOL, json!({})),
        support::canned_reply(REPLY),
    ]);
    let host = agent_host(dir.path(), provider.clone());
    let source =
        format!("{OPTION_SOURCE}\n{PERMISSION_SOURCE}\n{ECHO_PLUGIN_SOURCE}\n{AGENT_PLUGIN}");
    host.fs.seed(
        &dir.path().join("plugins").join(format!("{PLUGIN}.lua")),
        source.as_bytes().to_vec(),
    );
    host.host.load_source(PLUGIN, &source).unwrap();
    let rules = vec![
        StoredRule {
            tool: PERMISSION_TOOL.into(),
            scope: Some(ALLOWED_SCOPE.into()),
            effect: StoredEffect::Allow,
        },
        StoredRule {
            tool: PERMISSION_TOOL.into(),
            scope: Some(DENIED_SCOPE.into()),
            effect: StoredEffect::Deny,
        },
    ];
    let policy = PermissionSnapshot::from_stored(&rules, Some(yolo)).unwrap();
    for rule in policy.rules {
        host.root.template.permissions.add_session_rule(rule);
    }
    host.root.template.permissions.set_yolo(yolo);
    let path = dir.path().join(SAVED_IDS);
    command(
        &host,
        json!({ "action": "create", "kind": "permissions", "model": CHILD_MODEL, "path": path }),
    );
    command(&host, json!({ "action": "configure", "path": path }));
    command(
        &host,
        json!({ "action": "configure_authority", "model": CHILD_MODEL, "yolo": yolo }),
    );
    let child_id = saved(&host, &path)["agent_id"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    let session_id = host.session.id;
    let root_id = host.root.target.id();
    let coordinator = SessionCoordinatorHandle::resolve(session_id).unwrap();
    smol::block_on(bounded(
        coordinator.persist_history(host.history.load_full().as_ref().clone()),
    ))
    .unwrap();
    drop(coordinator);
    let state_dir = StateDir::from_path(dir.path().into());
    let mut stored = TestSession::load(session_id, &state_dir).unwrap();
    let folded = SessionStateView::fold(
        &support::normalized_history_epoch_state(stored.state()),
        stored.agent_revisions(),
    )
    .unwrap();
    for id in [root_id, child_id] {
        let config = folded.scopes[&Some(id)].config.as_ref().unwrap();
        assert_eq!(config.model, support::model_id(CHILD_MODEL));
        assert!(config.fast && config.workflow);
        assert_eq!(config.mode.id, "plan");
        assert_eq!(
            config.thinking.map(ThinkingConfig::from),
            Some(ThinkingConfig::Effort(Effort::High))
        );
    }
    let options = &folded.scopes[&Some(root_id)]
        .config
        .as_ref()
        .unwrap()
        .options;
    assert_eq!(options.values[OPTION], SAVED_OPTION_VALUE);
    assert_eq!(options.values[TRANSIENT_OPTION], SAVED_OPTION_VALUE);
    assert_eq!(folded.scopes[&None].rules, rules);
    assert_eq!(folded.scopes[&None].yolo, Some(yolo));
    let files = host.fs.files();
    drop(host);
    stored.meta.mode = Some(StoredMode::Build);
    stored.meta.thinking = Some(ThinkingConfig::Effort(Effort::Low).into());
    stored.meta.fast = false;
    stored.meta.workflow = false;
    stored.meta.yolo = Some(!yolo);
    stored
        .meta
        .session_options
        .insert(OPTION.into(), INITIAL_OPTION_VALUE.into());
    stored
        .meta
        .session_options
        .insert(TRANSIENT_OPTION.into(), SAVED_OPTION_VALUE.into());
    stored.meta.session_rules = rules
        .iter()
        .cloned()
        .map(|mut rule| {
            rule.effect = match rule.effect {
                StoredEffect::Allow => StoredEffect::Deny,
                StoredEffect::Deny => StoredEffect::Allow,
            };
            rule
        })
        .collect();
    let mut child = stored.agents()[&child_id].clone();
    let spawn_model = &mut child.spec.as_mut().unwrap().model;
    spawn_model.model = support::model_id(UPDATED_CHILD_MODEL).into();
    spawn_model.settings.thinking = Some(ThinkingConfig::Effort(Effort::Low));
    spawn_model.settings.fast = Some(false);
    child.updated_seq = stored.next_state_seq();
    stored.push_agent_revision(child.updated_seq, child.clone());
    forget(&state_dir, session_id).unwrap();
    stored.save(&state_dir).unwrap();
    let reloaded = TestSession::load(session_id, &state_dir).unwrap();
    let mut expected = folded;
    expected.agents.insert(child_id, child);
    assert_eq!(
        SessionStateView::fold(
            &support::normalized_history_epoch_state(reloaded.state()),
            reloaded.agent_revisions(),
        )
        .unwrap(),
        expected
    );
    let fs = Arc::new(InMemoryFs::new());
    for (path, bytes) in files {
        fs.seed(&path, bytes);
    }
    let host = RestartHost::open_with_provider(
        dir.path(),
        session_id,
        fs,
        vec![PLUGIN.into()],
        provider.clone(),
    );
    assert!(!host.manager.is_live(child_id));
    command(
        &host,
        json!({ "action": "check_authority", "path": path, "model": CHILD_MODEL, "yolo": yolo }),
    );
    assert!(!host.manager.is_live(child_id));
    assert_eq!(provider.request_count(), 2);
    assert_eq!(
        host.root.template.permissions.snapshot().stored_rules(),
        rules
    );
    assert_eq!(host.root.template.permissions.persisted_yolo(), Some(yolo));
    let tool = ToolKey::native(PERMISSION_TOOL);
    assert!(matches!(
        host.root
            .template
            .permissions
            .check(&tool, ALLOWED_SCOPE, None),
        PermissionCheck::Allowed
    ));
    assert!(matches!(
        host.root
            .template
            .permissions
            .check(&tool, DENIED_SCOPE, None),
        PermissionCheck::Denied
    ));
    for enabled in [!yolo, yolo] {
        command(&host, json!({ "action": "set_yolo", "yolo": enabled }));
        assert_eq!(
            host.root.template.permissions.persisted_yolo(),
            Some(enabled)
        );
        let snapshot = host.manager.journal().snapshot();
        let folded = snapshot.fold().unwrap();
        assert_eq!(folded.scopes[&None].yolo, Some(enabled));
    }
    command(
        &host,
        json!({ "action": "resume", "kind": "permissions", "path": path, "model": CHILD_MODEL }),
    );
    command(
        &host,
        json!({ "action": "check_authority", "path": path, "model": CHILD_MODEL, "yolo": yolo }),
    );
    let requests = provider.requests.lock().unwrap();
    assert_eq!(requests.len(), 4);
    assert!(requests[2].opts.fast);
    assert_eq!(
        requests[2].opts.thinking,
        ThinkingConfig::Effort(Effort::High)
    );
    let observed = requests[3]
        .messages
        .iter()
        .rev()
        .flat_map(|message| message.content.iter().rev())
        .find_map(|block| {
            if let ContentBlock::ToolResult {
                content,
                is_error: false,
                ..
            } = block
            {
                serde_json::from_str::<Value>(content).ok()
            } else {
                None
            }
        })
        .expect("restored permission probe must return a successful JSON tool result");
    assert_eq!(observed, json!({ "allowed": true, "denied": true }));
}

struct FailedActivation {
    root: TrustedTarget,
    cancel: bool,
}

impl OrchestrationServices for FailedActivation {
    fn resolve_target(
        &self,
        _: Option<&CommandInvocation>,
    ) -> Result<Option<TrustedTarget>, String> {
        Ok(Some(self.root.clone()))
    }

    fn validate_target(&self, target: &AgentRef) -> Result<(), String> {
        assert!(self.root.target.same_manager(target));
        Ok(())
    }

    fn template(&self, target: &AgentRef) -> Result<ToolContext, String> {
        self.validate_target(target)?;
        Ok(self.root.template.clone())
    }

    fn register_child_activation(
        &self,
        _: TrustedTarget,
        _: String,
        actor: &AgentActorHandle,
        _: &AgentIncarnation,
    ) -> Result<(), String> {
        if self.cancel {
            actor.close();
            Ok(())
        } else {
            Err(ACTIVATION_INSTALL_ERROR.into())
        }
    }
}

#[test_case(None; "successful_install")]
#[test_case(Some(false); "failed_install_preserves_saved_config_then_retries")]
#[test_case(Some(true); "cancelled_install_preserves_saved_config_then_retries")]
fn restart_child_with_blocked_saved_plan_falls_back_to_read_only_before_provider_request(
    cancel_install: Option<bool>,
) {
    let dir = tempfile::tempdir().unwrap();
    let provider = RestartProvider::new(vec![
        support::canned_reply(REPLY),
        support::canned_reply(REPLY),
    ]);
    let host = agent_host(dir.path(), provider.clone());
    let path = dir.path().join(SAVED_IDS);
    command(
        &host,
        json!({ "action": "create", "model": CHILD_MODEL, "path": path }),
    );
    let child_id = saved(&host, &path)["agent_id"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    let stored =
        TestSession::load(host.session.id, &StateDir::from_path(dir.path().into())).unwrap();
    let folded = stored.latest_state().unwrap();
    let config = folded.scopes[&Some(child_id)].config.as_ref().unwrap();
    assert_eq!(config.mode.id, "plan");
    let plan_path = config.mode.restrict_write_to.as_ref().unwrap();
    if plan_path.exists() {
        std::fs::remove_file(plan_path).unwrap();
    }
    std::fs::create_dir_all(plan_path).unwrap();
    let host = host.restart_host(dir.path());
    assert!(!host.manager.is_live(child_id));
    assert_eq!(provider.request_count(), 1);
    let host = if let Some(cancel) = cancel_install {
        host.host
            .event_handle()
            .install_orchestration_services(Arc::new(FailedActivation {
                root: host.root.clone(),
                cancel,
            }));
        host.host.wait_for_worker_barrier_for_test();
        let error = if cancel {
            ReactivationError::Cancelled.to_string()
        } else {
            ACTIVATION_INSTALL_ERROR.into()
        };
        reject_without_mutation(&host, &provider, &path, &error, false);
        assert!(!host.manager.is_live(child_id));
        host.restart_host(dir.path())
    } else {
        host
    };
    *provider.expected_config.lock().unwrap() = Some((
        StateDir::from_path(dir.path().into()),
        host.session.id.into(),
        child_id,
        "recovery_read_only".into(),
    ));
    command(
        &host,
        json!({ "action": "resume", "model": CHILD_MODEL, "mode": "recovery_read_only", "kind": "recovery_read_only", "reply": REPLY, "path": path, "cwd": dir.path() }),
    );
    let config = host
        .manager
        .lookup(child_id)
        .unwrap()
        .effective_config()
        .unwrap()
        .unwrap();
    assert_eq!(config.mode.id().key(), "recovery_read_only");
    let snapshot = host.manager.journal().snapshot();
    let folded = snapshot.fold().unwrap();
    assert_eq!(
        folded.scopes[&Some(child_id)]
            .config
            .as_ref()
            .unwrap()
            .mode
            .id,
        "recovery_read_only"
    );
    assert!(
        config
            .mode_def
            .as_ref()
            .unwrap()
            .restrict_write_to
            .is_none()
    );
    // The recorded tool list holds the tools of every mode; this one
    // allows none of them, so each call is refused.
    assert_eq!(config.mode_def.as_ref().unwrap().tools, Some(Vec::new()));
    assert_eq!(provider.requests.lock().unwrap().len(), 2);
}

#[test_case(false; "deleted_definition")]
#[test_case(true; "changed_definition")]
fn restart_custom_mode_keeps_saved_definition_instead_of_current_registry(changed: bool) {
    let dir = tempfile::tempdir().unwrap();
    let provider = RestartProvider::new(vec![
        support::canned_tool_use("restart_echo", json!({})),
        support::canned_reply(REPLY),
        support::canned_tool_use("restart_echo", json!({})),
        support::canned_reply(REPLY),
    ]);
    let host = agent_host(dir.path(), provider.clone());
    host.host.load_source("restart_mode", &format!(
        "assert(makima.api.mode.define({{ name = {CUSTOM_MODE:?}, label = '[SAVED AUDIT]', system_prompt = {SAVED_DIRECTIVE:?}, tools = {{ 'restart_echo' }} }}))"
    )).unwrap();
    let path = dir.path().join(SAVED_IDS);
    command(
        &host,
        json!({ "action": "create", "model": CHILD_MODEL, "mode": CUSTOM_MODE, "path": path }),
    );
    let child_id = saved(&host, &path)["agent_id"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    let before = host
        .manager
        .lookup(child_id)
        .unwrap()
        .effective_config()
        .unwrap()
        .unwrap()
        .mode_def
        .clone()
        .unwrap();
    let host = host.restart_host(dir.path());
    if changed {
        host.host.load_source("restart_mode", &format!(
            "assert(makima.api.mode.define({{ name = {CUSTOM_MODE:?}, label = '[CHANGED AUDIT]', system_prompt = {CHANGED_DIRECTIVE:?}, tools = {{ 'restart_extra' }} }}))"
        )).unwrap();
    }
    command(
        &host,
        json!({ "action": "resume", "model": CHILD_MODEL, "mode": CUSTOM_MODE, "path": path, "cwd": dir.path() }),
    );
    let after = host
        .manager
        .lookup(child_id)
        .unwrap()
        .effective_config()
        .unwrap()
        .unwrap()
        .mode_def
        .clone()
        .unwrap();
    assert_eq!(after.label, before.label);
    assert_eq!(after.system_prompt, before.system_prompt);
    assert_eq!(after.tools, before.tools);
    assert_eq!(after.restrict_write_to, before.restrict_write_to);
    let requests = provider.requests.lock().unwrap();
    assert_eq!(requests.len(), 4);
    assert!(requests[0].system.contains(SAVED_DIRECTIVE));
    assert_eq!(requests[2].system, requests[0].system);
    assert!(!requests[2].system.contains(CHANGED_DIRECTIVE));
    assert_eq!(requests[2].tools, requests[0].tools);
    assert_eq!(support::tool_names(&requests[2].tools), ["restart_echo"]);
}

#[test]
fn concurrent_public_lua_sends_reactivate_one_resident_and_keep_both_turns() {
    let dir = tempfile::tempdir().unwrap();
    let provider = RestartProvider::new(vec![
        support::canned_reply(REPLY),
        support::canned_reply(REPLY),
        support::canned_reply(REPLY),
    ]);
    let host = agent_host(dir.path(), provider.clone());
    let path = dir.path().join(SAVED_IDS);
    command(
        &host,
        json!({ "action": "create", "model": CHILD_MODEL, "path": path }),
    );
    let child_id = saved(&host, &path)["agent_id"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    let (entered, discovery) = flume::bounded(1);
    let (release, released) = flume::bounded(1);
    let calls = Arc::new(Mutex::new(0));
    let parsed = support::model_id(CHILD_MODEL);
    let (provider_id, model_id) = (parsed.provider.as_ref(), parsed.id.as_ref());
    let registry = Arc::new(ProviderRegistry::new(
        vec![RegisteredProvider {
            id: provider_id.into(),
            display_name: provider_id.into(),
            models: Vec::new(),
            backend: Arc::new(DiscoveredModels {
                models: Arc::new(Mutex::new(Ok(vec![ModelInfo::id_only(model_id.into())]))),
                calls: Arc::clone(&calls),
                discovery_gate: Some((entered, released)),
            }),
            auth: AuthSpec::default(),
            docs: None,
        }],
        ModelTiers::default(),
    ));
    let host = host.restart_host_with_provider_registry(dir.path(), registry);
    assert!(!host.manager.is_live(child_id));
    let finished = run_command(
        &host.host.command_registry(),
        &format!(
            "{COMMAND} {}",
            json!({ "action": "concurrent", "path": path, "messages": CONCURRENT_MESSAGES })
        ),
        0,
        Some(host.root.clone()),
    );
    smol::block_on(bounded(discovery.recv_async())).unwrap();
    host.host.wait_for_worker_barrier_for_test();
    assert_eq!(*calls.lock().unwrap(), 1);
    assert_eq!(provider.request_count(), 1);
    release.send(()).unwrap();
    assert_eq!(
        smol::block_on(bounded(finished.recv_async())).unwrap(),
        Ok(())
    );
    assert_eq!(*calls.lock().unwrap(), 1);
    assert!(host.manager.is_live(child_id));
    assert_eq!(provider.request_count(), 3);
    let latest_turn = host
        .manager
        .actor(child_id)
        .unwrap()
        .latest_ticket()
        .unwrap()
        .turn_id();
    smol::block_on(bounded(
        host.manager
            .journal()
            .wait_terminal_conversion(child_id, latest_turn),
    ))
    .unwrap();
    let coordinator = SessionCoordinatorHandle::resolve(host.session.id).unwrap();
    smol::block_on(bounded(
        coordinator.persist_history(host.history.load_full().as_ref().clone()),
    ))
    .unwrap();
    let stored =
        TestSession::load(host.session.id, &StateDir::from_path(dir.path().into())).unwrap();
    assert_eq!(
        stored.latest_state().unwrap().scopes[&Some(child_id)]
            .results
            .len(),
        3
    );
    let requests = provider.requests.lock().unwrap();
    let history = serde_json::to_string(&requests[2].messages).unwrap();
    for message in CONCURRENT_MESSAGES {
        assert!(history.contains(message));
    }
}

#[test]
fn grandchild_cannot_gain_mcp_after_restart() {
    const MODE: &str = "build";
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join(SAVED_IDS);
    let provider = RestartProvider::new(vec![
        support::canned_tool_use(SPAWN_MCP_GRANDCHILD_TOOL, json!({ "path": path })),
        support::canned_reply(REPLY),
        support::canned_reply(REPLY),
        support::canned_reply(REPLY),
    ]);
    let mcp = || {
        Some(stub_session_with_result(
            &[("server.lookup", MCP_DESCRIPTION)],
            MCP_FRESH_REPLY,
        ))
    };
    let host = agent_host_with_mcp(dir.path(), provider.clone(), mcp());
    command(
        &host,
        json!({ "action": "create", "kind": "blocked_mcp", "model": CHILD_MODEL, "mode": MODE, "path": path }),
    );
    let host = host.restart_host_with_mcp(dir.path(), mcp());
    command(
        &host,
        json!({ "action": "resume", "kind": "recovery_read_only", "reply": REPLY,
            "model": CHILD_MODEL, "mode": MODE, "path": path }),
    );
    let requests = provider.requests.lock().unwrap();
    let [_, live, _, resumed] = requests.as_slice() else {
        panic!("expected two parent requests and one grandchild request on each side of restart");
    };
    for request in [live, resumed] {
        assert!(
            request
                .tools
                .as_array()
                .unwrap()
                .iter()
                .all(|tool| { tool["name"] != TOOL_SEARCH_TOOL_NAME && tool["name"] != MCP_TOOL })
        );
    }
}

#[test]
fn missing_mcp_restart_is_read_only_then_fresh_transport_executes_saved_tool() {
    let dir = tempfile::tempdir().unwrap();
    let provider = RestartProvider::new(vec![
        support::canned_tool_use(MCP_TOOL, json!({})),
        support::canned_reply(REPLY),
        support::canned_tool_use(MCP_TOOL, json!({})),
        support::canned_reply(REPLY),
    ]);
    let host = agent_host_with_mcp(
        dir.path(),
        provider.clone(),
        Some(stub_session_with_result(
            &[("server.lookup", MCP_DESCRIPTION)],
            MCP_OLD_REPLY,
        )),
    );
    let path = dir.path().join(SAVED_IDS);
    command(
        &host,
        json!({ "action": "create", "kind": "mcp", "model": CHILD_MODEL, "path": path }),
    );
    let host = host.restart_host_with_mcp(dir.path(), None);
    reject_without_mutation(&host, &provider, &path, MCP_UNAVAILABLE, false);
    reject_without_mutation(&host, &provider, &path, MCP_UNAVAILABLE, false);
    let host = host.restart_host_with_mcp(
        dir.path(),
        Some(stub_session_with_result(
            &[("server.lookup", "current MCP description")],
            MCP_FRESH_REPLY,
        )),
    );
    command(
        &host,
        json!({ "action": "resume", "kind": "mcp", "model": CHILD_MODEL, "path": path }),
    );
    let requests = provider.requests.lock().unwrap();
    assert_eq!(requests.len(), 4);
    assert_eq!(requests[2].tools, requests[0].tools);
    assert_eq!(requests[2].tools[0]["description"], MCP_DESCRIPTION);
    for (request, expected) in [
        (&requests[1], MCP_OLD_REPLY),
        (&requests[3], MCP_FRESH_REPLY),
    ] {
        assert!(
            request
                .messages
                .iter()
                .rev()
                .flat_map(|message| message.content.iter().rev())
                .find_map(|block| {
                    if let ContentBlock::ToolResult {
                        content,
                        is_error: false,
                        ..
                    } = block
                    {
                        Some(content)
                    } else {
                        None
                    }
                })
                .unwrap()
                .contains(expected)
        );
    }
}

fn tool_results(request: &Request) -> impl Iterator<Item = &str> {
    request
        .messages
        .iter()
        .flat_map(|message| &message.content)
        .filter_map(|block| match block {
            ContentBlock::ToolResult { content, .. } => Some(content.as_str()),
            _ => None,
        })
}

/// The block holds for the run that names it: a restored agent is not offered
/// the tool and no route to it works. Its saved tools stay as they were, so
/// the next run without the block gives the tool back.
#[test_case("all_tools", BASH_TOOL_NAME, BASH_REFUSED; "direct_call")]
#[test_case("all_tools", BATCH_TOOL_NAME, BASH_REFUSED; "through_batch")]
#[test_case("all_tools", CODE_EXECUTION_TOOL_NAME, BASH_UNBOUND; "through_code_execution")]
#[test_case("all_tools", INHERITING_TOOL, BASH_REFUSED; "through_its_own_child")]
#[test_case("fork", BASH_TOOL_NAME, BASH_REFUSED; "direct_call_of_a_fork")]
fn restart_with_blocked_tool_withholds_it_from_saved_child(
    kind: &str,
    called: &str,
    refusal: &str,
) {
    const MODE: &str = "build";
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join(SAVED_IDS);
    let bash = || support::canned_tool_use(BASH_TOOL_NAME, json!({}));
    let resumed_turn = || {
        let call = match called {
            BATCH_TOOL_NAME => {
                json!({ "tool_calls": [{ "tool": BASH_TOOL_NAME, "parameters": {} }] })
            }
            CODE_EXECUTION_TOOL_NAME => json!({ "code": format!("await {BASH_TOOL_NAME}()") }),
            INHERITING_TOOL => json!({ "path": dir.path().join("grandchild.json") }),
            _ => json!({}),
        };
        let mut replies = vec![support::canned_tool_use(called, call)];
        if called == INHERITING_TOOL {
            replies.extend([bash(), support::canned_reply(REPLY)]);
        }
        replies.push(support::canned_reply(REPLY));
        replies
    };
    let mut replies = vec![support::canned_reply(REPLY)];
    replies.extend(resumed_turn());
    replies.extend(resumed_turn());
    let provider = RestartProvider::new(replies);
    let mut host = agent_host_with_options(
        dir.path(),
        provider.clone(),
        &[
            (BASH_TOOL_NAME, BASH_SOURCE),
            (BATCH_TOOL_NAME, BATCH_SOURCE),
            (CODE_EXECUTION_TOOL_NAME, CODE_EXECUTION_SOURCE),
        ],
        RestartOptions {
            // A fork reports to the root, whose turns must end for a restart.
            root_turn: Some(Arc::new(|_| Box::pin(async { None }))),
            ..Default::default()
        },
    );
    command(
        &host,
        json!({ "action": "create", "kind": kind, "model": CHILD_MODEL, "mode": MODE, "path": path }),
    );
    let child_id = saved(&host, &path)["agent_id"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    let saved_spec = |host: &RestartHost| {
        serde_json::to_value(host.manager.journal().agent(child_id).unwrap().spec).unwrap()
    };
    let spec = saved_spec(&host);
    for blocked in [true, false] {
        let config = AgentConfig {
            disabled_tools: blocked.then(|| BASH_TOOL_NAME.into()).into_iter().collect(),
            ..AgentConfig::default()
        };
        host = host.restart_host_with_config(dir.path(), config);
        let earlier = provider.request_count();
        command(
            &host,
            json!({ "action": "resume", "kind": "recovery_read_only", "reply": REPLY,
                "model": CHILD_MODEL, "mode": MODE, "path": path }),
        );
        assert_eq!(saved_spec(&host), spec);
        let requests = provider.requests.lock().unwrap();
        let resumed = &requests[earlier..];
        for request in resumed {
            let offered = support::tool_names(&request.tools);
            assert_eq!(
                offered.iter().any(|name| name == BASH_TOOL_NAME),
                !blocked,
                "{offered:?}"
            );
        }
        let results: Vec<_> = resumed.iter().flat_map(tool_results).collect();
        let expected = if blocked { refusal } else { BASH_RAN };
        assert!(
            results.iter().any(|result| result.contains(expected)),
            "{results:?}"
        );
        assert_eq!(
            results.iter().any(|result| result.contains(BASH_RAN)),
            !blocked,
            "{results:?}"
        );
        if !blocked {
            assert_eq!(resumed[0].tools, requests[0].tools);
        }
    }
}

/// Whether {request} shows the model an MCP tool, as a schema of its own or
/// by its name in the `tool_search` catalog.
fn shows_mcp_tool(request: &Request, wire_name: &str, catalog_name: &str) -> bool {
    request.tools.as_array().unwrap().iter().any(|tool| {
        tool["name"] == wire_name
            || tool["name"] == TOOL_SEARCH_TOOL_NAME
                && tool["description"].as_str().unwrap().contains(catalog_name)
    })
}

#[derive(Clone, Copy)]
enum McpOffer {
    Upfront,
    Deferred,
}

/// A fork sends its saved schemas as they are, so a blocked MCP tool has to
/// leave them, and the saved `tool_search` catalog too. Its record keeps both,
/// so the next run without the block gives the tool back.
#[test_case("fork", McpOffer::Upfront, MCP_KEY, true; "fork_upfront")]
#[test_case("fork", McpOffer::Deferred, MCP_KEY, true; "fork_deferred")]
#[test_case("fork", McpOffer::Deferred, MCP_SERVER_KEY, false; "fork_deferred_whole_server")]
#[test_case("mcp", McpOffer::Deferred, MCP_KEY, true; "subagent_with_saved_definition")]
#[test_case("all_tools", McpOffer::Deferred, MCP_KEY, true; "subagent_deferred")]
#[test_case("all_tools", McpOffer::Upfront, MCP_KEY, true; "subagent_upfront")]
fn restart_with_blocked_mcp_tool_withholds_it_from_saved_child(
    kind: &str,
    offer: McpOffer,
    blocked: &str,
    offers_other: bool,
) {
    let dir = tempfile::tempdir().unwrap();
    let runs =
        resume_with_and_without_block(dir.path(), kind, offer, blocked, (MCP_TOOL, json!({})));
    for request in &runs.blocked {
        assert!(
            !shows_mcp_tool(request, MCP_TOOL, MCP_CATALOG_NAME),
            "{}",
            request.tools
        );
        assert_eq!(
            shows_mcp_tool(request, OTHER_MCP_TOOL, OTHER_MCP_CATALOG_NAME),
            offers_other,
            "{}",
            request.tools
        );
    }
    let refused: Vec<_> = runs.blocked.iter().flat_map(tool_results).collect();
    assert_eq!(refused, [MCP_REFUSED]);
    assert_eq!(runs.unblocked[0].tools, runs.saved[0].tools);
    assert_eq!(
        tool_results(runs.unblocked.last().unwrap()).last(),
        Some(MCP_FRESH_REPLY)
    );
}

/// Without `tool_search` nothing may stay deferred, or a tool would be hidden
/// and still callable, so the fork gets the schemas, as a new agent does.
#[test]
fn restart_with_blocked_tool_search_sends_a_saved_fork_its_tools_upfront() {
    let dir = tempfile::tempdir().unwrap();
    let runs = resume_with_and_without_block(
        dir.path(),
        "fork",
        McpOffer::Deferred,
        TOOL_SEARCH_TOOL_NAME,
        (TOOL_SEARCH_TOOL_NAME, json!({ "query": MCP_CATALOG_NAME })),
    );
    for request in &runs.blocked {
        let offered = support::tool_names(&request.tools);
        assert!(
            !offered.iter().any(|name| name == TOOL_SEARCH_TOOL_NAME),
            "{offered:?}"
        );
        for tool in [MCP_TOOL, OTHER_MCP_TOOL] {
            assert!(offered.iter().any(|name| name == tool), "{offered:?}");
        }
    }
    let refused: Vec<_> = runs.blocked.iter().flat_map(tool_results).collect();
    let [refused] = refused.as_slice() else {
        panic!("{refused:?}");
    };
    assert!(refused.ends_with(TOOL_SEARCH_TOOL_NAME), "{refused}");
    assert_eq!(runs.unblocked[0].tools, runs.saved[0].tools);
}

/// The requests of a child with MCP tools: before it was saved, in a run that
/// blocks a tool, and in a later run that does not.
struct BlockedRuns {
    saved: Vec<Request>,
    blocked: Vec<Request>,
    unblocked: Vec<Request>,
}

/// Saves a child of {kind}, then restarts and resumes it twice, first with
/// {blocked} in the denylist. Each time it calls {tool} with {input}. Its saved
/// specification must not change.
fn resume_with_and_without_block(
    dir: &Path,
    kind: &str,
    offer: McpOffer,
    blocked: &str,
    (tool, input): (&str, Value),
) -> BlockedRuns {
    const MODE: &str = "build";
    let path = dir.join(SAVED_IDS);
    let call = || support::canned_tool_use(tool, input.clone());
    let reply = || support::canned_reply(REPLY);
    let provider = RestartProvider::new(vec![reply(), call(), reply(), call(), reply()]);
    let stub = match offer {
        McpOffer::Upfront => stub_upfront_session_with_result,
        McpOffer::Deferred => stub_session_with_result,
    };
    let tools = [
        (MCP_KEY, MCP_DESCRIPTION),
        (OTHER_MCP_KEY, OTHER_MCP_DESCRIPTION),
    ];
    let mut host = agent_host_with_options(
        dir,
        provider.clone(),
        &[],
        RestartOptions {
            mcp: Some(stub(&tools, MCP_FRESH_REPLY)),
            // A fork reports to the root, whose turns must end for a restart.
            root_turn: Some(Arc::new(|_| Box::pin(async { None }))),
            ..Default::default()
        },
    );
    command(
        &host,
        json!({ "action": "create", "kind": kind, "mcp": true, "model": CHILD_MODEL, "mode": MODE, "path": path }),
    );
    let child_id = saved(&host, &path)["agent_id"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    let saved_spec = |host: &RestartHost| {
        serde_json::to_value(host.manager.journal().agent(child_id).unwrap().spec).unwrap()
    };
    let spec = saved_spec(&host);
    let take_requests = || std::mem::take(&mut *provider.requests.lock().unwrap());
    let mut runs = vec![take_requests()];
    for disabled_tools in [vec![blocked.to_owned()], Vec::new()] {
        let config = AgentConfig {
            disabled_tools,
            ..AgentConfig::default()
        };
        host = host.restart_host_with_config(dir, config);
        command(
            &host,
            json!({ "action": "resume", "kind": "recovery_read_only", "reply": REPLY,
                "model": CHILD_MODEL, "mode": MODE, "path": path }),
        );
        assert_eq!(saved_spec(&host), spec);
        runs.push(take_requests());
    }
    let [saved, blocked, unblocked] = runs.try_into().ok().unwrap();
    BlockedRuns {
        saved,
        blocked,
        unblocked,
    }
}
