use super::{
    ARGUMENT_ENUM_ERR, ARGUMENT_HINT_ERR, ARGUMENT_KEYS, ARGUMENT_NAME_ERR, ARGUMENT_OPTIONAL_ERR,
    ARGUMENT_TYPE_ERR, ARGUMENT_VARIADIC_ERR, ARGUMENTS_ERR, COMPLETION_KEYS, ENUM_ARGUMENT_KEYS,
    TUI_ONLY_ERR,
};
use crate::agent_errors::AgentApiError;
use crate::api::registry::release_keys;
use crate::api::util::command::{
    ArgumentCompletion, ArgumentCompletionNavigation, CommandEntry, CommandHandlerMap,
    PendingCommandMap,
};
use crate::api::util::ctx::LuaCtx;
use crate::api::util::pair::{Pair, err_pair, try_pair};
use crate::orchestration::{PinnedCommandTarget, TrustedTarget, detached_outcome, services};
use crate::runtime::{command_depth, command_invocation};
use makima_commands::{
    ArgumentKind, CommandArguments, CommandContent, CompletionPolicy, PositionalArgument,
};
use makima_domain::LockExt;
use makima_lua_macro::lua_fn;
use mlua::{Function, Lua, Result as LuaResult, Table, UserDataRef, Value as LuaValue};
use std::sync::Arc;

/// Register a slash-command that appears in the user input bar.
///
/// Slash commands let the user trigger plugin actions by typing `/name` in the
/// input. Use them for interactive workflows that do not need the model, such as
/// browsing memory files or toggling settings.
///
/// @param spec table Command specification:
///   name        (string)   Required. The command name (e.g. "/hello"; a leading
///                            slash is added when missing).
///   description (string)   Optional. Short description shown in the command palette.
///   tui_only    (boolean)   Required. If true, the command is available only in the interactive TUI.
///   argument_hint (string)  Optional. Short hint describing the command arguments.
///   arguments   (array)    Optional. A dense typed positional schema. Each
///                            descriptor has a unique non-empty `name` and a
///                            `type` of `string`, `integer`, `enum`, `file`,
///                            `directory`, or `model`. Enum descriptors also require a
///                            non-empty `choices` array of distinct strings.
///                            A `model` token is `provider/model-id` text with
///                            optional `key=value` options (trailing tokens on a
///                            variadic argument, or the brace form
///                            `provider/model-id{key=value,...}`). The handler
///                            receives each token parsed in `opts.values`: a
///                            selection table `{provider, id, thinking, fast}`
///                            with absent fields nil, or `{query, thinking, fast}`
///                            when the text has no `/` and names no exact model.
///                            `fargs` keeps the raw text. Trailing options complete only on a
///                            variadic model argument; the brace form completes
///                            in any position.
///                            `optional` and `variadic` are false by default.
///                            A required scalar consumes exactly one value. An
///                            optional scalar consumes zero or one value. A
///                            required variadic consumes one or more values.
///                            An optional variadic consumes zero or more values.
///                            Optional descriptors follow required descriptors.
///                            A variadic descriptor is last and consumes the
///                            remaining values. Typed input uses one quote-aware
///                            grammar. Unicode
///                            whitespace separates tokens outside quotes. Single
///                            and double quotes group text, adjacent quoted and
///                            unquoted fragments concatenate, and empty quotes
///                            produce an empty value. Backslashes are literal
///                            outside quotes and inside single quotes. Inside
///                            double quotes, only `\\"` and `\\\\` decode to a
///                            quote or backslash. Other backslashes stay literal.
///                            Shell expansion and operators are not supported.
///                            The command parser outer-trims the argument
///                            remainder before this grammar runs. Inner spaces,
///                            quotes, newlines inside quotes, and decoded values
///                            remain significant. Newlines separate tokens only
///                            outside quotes.
///   arguments   (table)    Use `{ raw = true }` for an unparsed argument
///                          remainder. Add `required = true` to reject empty
///                          input. Raw handlers receive `opts.args` only.
///   handler     (function) Required. Called as `handler(opts, ctx)` after the
///                          command arguments pass validation. `ctx` is a trusted
///                          invocation-scoped LuaCtx, or nil if the host has no
///                          agent target. `ctx:agent()` resolves its
///                          pinned agent; later focus changes do not retarget it.
///                          Retaining ctx does not extend its authority beyond
///                          the handler. Existing one-argument handlers still work.
///                          The command finishes when the handler returns, and
///                          fails with the handler's error if it raises.
///                          `opts.args` is
///                          the outer-trimmed original argument remainder. It
///                          keeps inner whitespace and source quotes. For typed
///                          commands, `opts.fargs` is the decoded token array
///                          and `opts.values` is a name-keyed table. String,
///                          enum, file, directory, and model values are strings.
///                          Integer values are Lua integers. A missing optional
///                          scalar is `nil`. A missing optional variadic is an
///                          empty array. A variadic value is always an array.
///                          File and directory values retain their decoded,
///                          non-empty, NUL-free spelling and are not expanded
///                          or checked for existence by type validation. Raw
///                          commands do not set `opts.fargs` or `opts.values`.
///                          Typed integers are signed decimal values with no
///                          separators or alternate bases. The inclusive exact
///                          range is `-9007199254740991` to
///                          `9007199254740991`.
///                            Completion is declared on each typed descriptor
///                            with `completion = false`, `completion = "disabled"`,
///                            or a provider table. A provider table contains exactly
///                            one of `items` and `get_items`, and may set `mode` to
///                            `"replace"` or `"extend"` (`"replace"` is the default).
///                            Defaults are enum choices in the core, file or
///                            directory discovery and model specs/options in
///                            the TUI. String and integer defaults are empty.
///                            Frontends that supply no model default (headless,
///                            ACP) offer no model completions. Provider callbacks receive the
///                            typed argument name, type, parsed preceding values,
///                            and the command completion context. Raw commands do
///                            not have argument completion providers.
/// @return
/// @return (boolean|nil, string|nil) true, or nil and an error. Returns nil and an error when called from a delegated tool handler.
/// @example
/// -- Documentation and test example. It is not bundled and never copies files.
/// local recorded
/// makima.api.register_command({
///   name = "/copy",
///   description = "Record typed path arguments",
///   tui_only = false,
///   arguments = {
///     { name = "source", type = "file" },
///     { name = "destination", type = "directory" },
///     { name = "policy", type = "enum", choices = { "skip", "overwrite" }, optional = true },
///   },
///   handler = function(opts)
///     recorded = opts.values
///   end,
/// })
/// -- `/copy "input file.txt" "build output" overwrite` records decoded values.
///
/// -- Raw commands preserve the complete argument remainder:
/// makima.api.register_command({
///   name = "/hello",
///   description = "Say hello",
///   tui_only = false,
///   arguments = { raw = true, required = true },
///   handler = function(opts)
///     recorded = opts.args
///   end,
/// })
#[lua_fn]
pub(super) fn register_command(
    lua: &Lua,
    #[ctx] pending: PendingCommandMap,
    #[ctx] plugin: Arc<str>,
    spec: Table,
) -> LuaResult<Pair<bool>> {
    if crate::runtime::in_delegated_tool(lua) {
        return Ok(err_pair(AgentApiError::DelegatedRegistration));
    }
    try_pair!(crate::runtime::validate_plugin_effect(lua));
    let registered = || -> LuaResult<()> { register_command_from_lua(lua, &spec, plugin, pending) };
    registered()?;
    Ok((Some(true), None))
}

/// Runs a slash command by name, as the explicit name-based executor: the
/// leading slash is optional, extra leading slashes are stripped, and the
/// name must resolve to a registered command (unknown names error, and the
/// `//` input escape does not apply to this API).
/// Works for built-ins, custom `/project:` and `/user:` commands, MCP
/// prompts, and commands other plugins registered.
///
/// Use it to alias a command you like under a name you prefer, instead of
/// reimplementing what it does. See `makima.ui.action` for the same idea
/// applied to keybound UI actions.
///
/// Pass the whole command line, arguments included: `"/cd ~/src"`. The
/// leading slash is optional. Names match exactly apart from case, so a typo
/// reports an error instead of running the closest command, and a cycle of
/// aliases stops with one too.
///
/// The call waits for the command's handler and returns its error when it
/// fails. A model turn, `/compact` or another long command it starts keeps
/// running after the call returns, so aliasing `/compact` does not block
/// your handler.
///
/// The command runs on the agent {ctx} is pinned to, through the frontend's
/// own command target for it, the same way in every frontend: a model turn
/// starts on that agent's session. Only `/btw` needs the TUI, because its
/// answer has nowhere else to show. Inside another command's handler the
/// nested command shares that handler's invocation, so one that needs more
/// than its handler -- a model turn, a custom Markdown command, `/compact`,
/// `/btw` -- reports an error instead of pretending it ran. Call it from a
/// keybinding or an autocmd if you need those. Only a trusted ctx (command,
/// keymap, autocmd) can run commands; delegated tool handlers cannot.
///
/// @param ctx LuaCtx? Trusted context naming the agent to run the command for. Required outside a command handler; a nested call shares its handler's invocation.
/// @param cmdline string Command line, e.g. `"/new"` or `"/cd ~/src"`.
/// @return (boolean|nil, string|nil) `true` once the command ran, or nil and an error message if it is unknown, failed or cannot run here.
/// @example
/// -- /resume as an alias for the built-in session picker:
/// makima.api.register_command({
///   name = "/resume",
///   description = "Alias for /sessions",
///   tui_only = false,
///   handler = function(_, ctx)
///     local ok, err = makima.api.run_command(ctx, "/sessions")
///     if not ok then
///       makima.ui.flash("could not run /sessions: " .. err)
///     end
///   end,
/// })
#[lua_fn]
pub(super) async fn run_command(
    lua: Lua,
    ctx: Option<UserDataRef<LuaCtx>>,
    cmdline: String,
) -> LuaResult<Pair<bool>> {
    if crate::runtime::in_delegated_tool(&lua) {
        return Ok(err_pair(AgentApiError::TrustedRunCommandRequired));
    }
    try_pair!(crate::runtime::validate_plugin_effect(&lua));
    let depth = command_depth(&lua).saturating_add(1);
    let cmdline = format!("/{}", cmdline.trim().trim_start_matches('/'));
    if let Some(invocation) = command_invocation(&lua) {
        if let Some(ctx) = &ctx {
            try_pair!(
                ctx.trusted(&lua)
                    .and_then(|trusted| trusted.validate_incarnation())
            );
        }
        let result = invocation
            .invocation
            .dispatch(CommandContent::from(cmdline.as_str()))
            .await;
        try_pair!(detached_outcome(&cmdline, result));
        return Ok((Some(true), None));
    }
    let Some(ctx) = ctx else {
        return Ok(err_pair(AgentApiError::TrustedRunCommandRequired));
    };
    let trusted = try_pair!(
        ctx.trusted(&lua)
            .map_err(|_| AgentApiError::TrustedRunCommandRequired.message())
    );
    try_pair!(trusted.validate_incarnation());
    let target = TrustedTarget {
        target: trusted.target.clone(),
        template: trusted.template.clone(),
    };
    let incarnation = try_pair!(trusted.target_incarnation(&trusted.target));
    let target = try_pair!(PinnedCommandTarget::pin_incarnation(target, incarnation));
    drop(ctx);
    let services = try_pair!(services(&lua).ok_or(AgentApiError::NoOrchestrationServices));
    let run = try_pair!(services.command_runner(&target.target));
    try_pair!(run(cmdline, depth, target).await);
    Ok((Some(true), None))
}

pub(super) fn parse_arguments(
    lua: &Lua,
    spec: &Table,
) -> LuaResult<(CommandArguments, Vec<Option<ArgumentCompletion>>)> {
    let value = spec.get::<LuaValue>("arguments")?;
    let Some(value) = (!matches!(value, LuaValue::Nil)).then_some(value) else {
        return Ok((CommandArguments::Positional(Arc::from([])), Vec::new()));
    };
    let LuaValue::Table(arguments) = value else {
        return Err(mlua::Error::runtime(ARGUMENTS_ERR));
    };
    if arguments.get::<Option<bool>>("raw")? == Some(true) {
        let required_value = arguments.get::<Option<LuaValue>>("required")?;
        let required = match required_value {
            None => false,
            Some(LuaValue::Boolean(value)) => value,
            Some(_) => return Err(mlua::Error::runtime(ARGUMENTS_ERR)),
        };
        if arguments.raw_len() != 0
            || arguments.pairs::<LuaValue, LuaValue>().count()
                != 1 + usize::from(required_value.is_some())
        {
            return Err(mlua::Error::runtime(ARGUMENTS_ERR));
        }
        return Ok((CommandArguments::Raw { required }, Vec::new()));
    }
    let mut parsed = Vec::new();
    let mut completions = Vec::new();
    let result = (|| {
        for argument in dense_sequence_values::<LuaValue>(&arguments, ARGUMENTS_ERR)? {
            let argument = match argument {
                LuaValue::Table(argument) => argument,
                _ => return Err(mlua::Error::runtime(ARGUMENTS_ERR)),
            };
            let name: String = argument
                .get("name")
                .map_err(|_| mlua::Error::runtime(ARGUMENT_NAME_ERR))?;
            if name.is_empty()
                || parsed
                    .iter()
                    .any(|item: &PositionalArgument| item.name.as_ref() == name)
            {
                return Err(mlua::Error::runtime(ARGUMENT_NAME_ERR));
            }
            let optional = match argument.get::<LuaValue>("optional")? {
                LuaValue::Nil => false,
                LuaValue::Boolean(value) => value,
                _ => return Err(mlua::Error::runtime(ARGUMENT_OPTIONAL_ERR)),
            };
            let variadic = match argument.get::<LuaValue>("variadic")? {
                LuaValue::Nil => false,
                LuaValue::Boolean(value) => value,
                _ => return Err(mlua::Error::runtime(ARGUMENT_VARIADIC_ERR)),
            };
            let kind = parse_argument_kind(&argument)?;
            let completion_value = argument.get::<LuaValue>("completion")?;
            let (completion, policy) = match &completion_value {
                LuaValue::Table(table) => {
                    let mode = table.get::<Option<LuaValue>>("mode")?;
                    let policy = table.get::<Option<LuaValue>>("policy")?;
                    if mode.is_some() && policy.is_some() {
                        return Err(mlua::Error::runtime(
                            "register_command: argument completion accepts only one of 'mode' or 'policy'",
                        ));
                    }
                    let policy = mode
                        .or(policy)
                        .map_or(Ok(CompletionPolicy::Replace), parse_completion_policy)?;
                    (Some(parse_argument_completion(lua, table)?), policy)
                }
                LuaValue::Nil | LuaValue::Boolean(false) | LuaValue::String(_) => {
                    (None, parse_completion_policy(completion_value)?)
                }
                _ => {
                    return Err(mlua::Error::runtime(
                        "register_command: argument 'completion' must be false, a policy string, or a table",
                    ));
                }
            };
            parsed.push(PositionalArgument {
                name: Arc::from(name),
                kind,
                optional,
                variadic,
                completion: policy,
            });
            completions.push(completion);
        }
        Ok(())
    })();
    if let Err(error) = result {
        for completion in completions.into_iter().flatten() {
            release_keys(lua, completion.into_keys());
        }
        return Err(error);
    }
    Ok((CommandArguments::Positional(parsed.into()), completions))
}

pub(super) fn dense_sequence_values<T: mlua::FromLua>(
    table: &Table,
    error: &'static str,
) -> LuaResult<Vec<T>> {
    let length = table.raw_len();
    let values = (1..=length)
        .map(|index| table.raw_get(index))
        .collect::<LuaResult<Vec<T>>>()?;
    let key_count = table.pairs::<LuaValue, LuaValue>().count();
    if key_count != length {
        return Err(mlua::Error::runtime(error));
    }
    Ok(values)
}

pub(super) fn reject_unknown_keys(table: &Table, allowed: &[&str], context: &str) -> LuaResult<()> {
    for pair in table.clone().pairs::<LuaValue, LuaValue>() {
        let (key, _) = pair?;
        let LuaValue::String(key) = key else {
            return Err(mlua::Error::runtime(format!(
                "register_command: {context} fields must use string keys"
            )));
        };
        let key = key.to_string_lossy();
        if !allowed.contains(&key.as_ref()) {
            return Err(mlua::Error::runtime(format!(
                "register_command: unknown {context} field '{key}'"
            )));
        }
    }
    Ok(())
}

pub(super) fn parse_argument_kind(argument: &Table) -> LuaResult<ArgumentKind> {
    let kind: String = argument
        .get("type")
        .map_err(|_| mlua::Error::runtime(ARGUMENT_TYPE_ERR))?;
    reject_unknown_keys(
        argument,
        if kind == "enum" {
            ENUM_ARGUMENT_KEYS
        } else {
            ARGUMENT_KEYS
        },
        "argument",
    )?;
    match kind.as_str() {
        "string" => Ok(ArgumentKind::String),
        "integer" => Ok(ArgumentKind::Integer),
        "file" => Ok(ArgumentKind::File),
        "directory" => Ok(ArgumentKind::Directory),
        "model" => Ok(ArgumentKind::Model),
        "enum" => {
            let choices: Table = argument
                .get("choices")
                .map_err(|_| mlua::Error::runtime(ARGUMENT_ENUM_ERR))?;
            let choices = dense_sequence_values::<String>(&choices, ARGUMENT_ENUM_ERR)?
                .into_iter()
                .map(Arc::<str>::from)
                .collect::<Vec<_>>();
            let mut unique = std::collections::HashSet::new();
            if choices.is_empty() || choices.iter().any(|choice| !unique.insert(choice.as_ref())) {
                return Err(mlua::Error::runtime(ARGUMENT_ENUM_ERR));
            }
            Ok(ArgumentKind::Enum(choices.into()))
        }
        _ => Err(mlua::Error::runtime(ARGUMENT_TYPE_ERR)),
    }
}

pub(super) fn parse_argument_completion(lua: &Lua, spec: &Table) -> LuaResult<ArgumentCompletion> {
    reject_unknown_keys(spec, COMPLETION_KEYS, "completion")?;
    let items = spec.get::<Option<Table>>("items")?;
    let get_items = spec.get::<Option<Function>>("get_items")?;
    if items.is_some() == get_items.is_some() {
        return Err(mlua::Error::runtime(
            "register_command: completion requires exactly one of 'items' or 'get_items'",
        ));
    }
    let on_highlight = spec.get::<Option<Function>>("on_highlight")?;
    let on_accept = spec.get::<Option<Function>>("on_accept")?;
    let on_cancel = spec.get::<Option<Function>>("on_cancel")?;
    let navigation = match spec.get::<Option<String>>("navigation")? {
        None => None,
        Some(value) if value == "directory" => Some(ArgumentCompletionNavigation::Directory),
        Some(_) => {
            return Err(mlua::Error::runtime(
                "register_command: completion navigation must be \"directory\"",
            ));
        }
    };
    let completion = if let Some(items) = items {
        lua.create_registry_value(items)?
    } else {
        lua.create_registry_value(get_items.expect("validated get_items"))?
    };
    let mut staged = ArgumentCompletion {
        completion,
        on_highlight: None,
        on_accept: None,
        on_cancel: None,
        navigation,
    };
    let result = (|| {
        staged.on_highlight = on_highlight
            .map(|function| lua.create_registry_value(function))
            .transpose()?;
        staged.on_accept = on_accept
            .map(|function| lua.create_registry_value(function))
            .transpose()?;
        staged.on_cancel = on_cancel
            .map(|function| lua.create_registry_value(function))
            .transpose()?;
        Ok(())
    })();
    if let Err(error) = result {
        release_keys(lua, staged.into_keys());
        return Err(error);
    }
    Ok(staged)
}

pub(super) fn parse_completion_policy(value: LuaValue) -> LuaResult<CompletionPolicy> {
    match value {
        LuaValue::Nil => Ok(CompletionPolicy::Default),
        LuaValue::Boolean(false) => Ok(CompletionPolicy::Disabled),
        LuaValue::Boolean(true) => Err(mlua::Error::runtime(
            "register_command: argument completion policy must be false, disabled, replace, or extend",
        )),
        LuaValue::String(value) => match value.to_string_lossy().as_ref() {
            "disabled" => Ok(CompletionPolicy::Disabled),
            "replace" => Ok(CompletionPolicy::Replace),
            "extend" => Ok(CompletionPolicy::Extend),
            _ => Err(mlua::Error::runtime(
                "register_command: argument completion policy must be disabled, replace, or extend",
            )),
        },
        _ => Err(mlua::Error::runtime(
            "register_command: argument completion policy must be false or a string",
        )),
    }
}

pub(super) fn register_command_from_lua(
    lua: &Lua,
    spec: &Table,
    plugin: Arc<str>,
    pending: PendingCommandMap,
) -> LuaResult<()> {
    let mut name: String = spec
        .get("name")
        .map_err(|_| mlua::Error::runtime("register_command: missing 'name'"))?;
    if name.is_empty() {
        return Err(mlua::Error::runtime(
            "register_command: name must be non-empty",
        ));
    }
    if !name.starts_with('/') {
        name.insert(0, '/');
    }
    let description: String = spec.get("description").unwrap_or_default();
    let argument_hint = match spec.get::<LuaValue>("argument_hint")? {
        LuaValue::Nil => None,
        LuaValue::String(value) => Some(Arc::<str>::from(value.to_string_lossy().as_ref())),
        _ => return Err(mlua::Error::runtime(ARGUMENT_HINT_ERR)),
    };
    let tui_only = match spec.get::<LuaValue>("tui_only")? {
        LuaValue::Boolean(value) => value,
        _ => return Err(mlua::Error::runtime(TUI_ONLY_ERR)),
    };
    for (key, replacement) in [
        ("nargs", "use typed descriptors in 'arguments'"),
        (
            "completion",
            "set 'completion' on each typed descriptor in 'arguments'",
        ),
        (
            "argument_completion",
            "set 'completion' on each typed descriptor in 'arguments'",
        ),
        (
            "completions",
            "set 'completion' on each typed descriptor in 'arguments'",
        ),
    ] {
        if spec.contains_key(key)? {
            return Err(mlua::Error::runtime(format!(
                "register_command: unsupported field '{key}'; {replacement}"
            )));
        }
    }
    let handler: Function = spec
        .get("handler")
        .map_err(|_| mlua::Error::runtime("register_command: missing 'handler'"))?;
    if lua.app_data_ref::<CommandHandlerMap>().is_none() {
        return Err(mlua::Error::runtime("register_command: not initialized"));
    }
    let (arguments, argument_completions) = parse_arguments(lua, spec)?;
    let handler_key = match lua.create_registry_value(handler) {
        Ok(key) => key,
        Err(error) => {
            for completion in argument_completions.into_iter().flatten() {
                release_keys(lua, completion.into_keys());
            }
            return Err(error);
        }
    };
    let name: Arc<str> = Arc::from(name.as_str());
    let description: Arc<str> = Arc::from(description.as_str());

    let entry = CommandEntry {
        generation: crate::runtime::next_command_generation(),
        handler: handler_key,
        description,
        argument_hint,
        arguments,
        tui_only,
        argument_completions,
    };

    if crate::runtime::loading_plugin_is(lua, &plugin) {
        let mut pending = pending.lock_unpoisoned();
        if let Some(previous) = pending.insert(Arc::clone(&name), entry) {
            release_keys(lua, previous.into_keys());
        }
        return Ok(());
    }

    let mut previous = {
        let mut map = lua
            .app_data_mut::<CommandHandlerMap>()
            .expect("command handler map checked before staging registry keys");
        let commands = map.entry(Arc::clone(&plugin)).or_default();
        commands.insert(Arc::clone(&name), entry)
    };

    if let Err(error) = crate::runtime::publish_registered_commands(lua, &plugin) {
        let failed = if let Some(mut map) = lua.app_data_mut::<CommandHandlerMap>() {
            let (failed, empty) = if let Some(commands) = map.get_mut(&plugin) {
                let failed = commands.remove(&name);
                if let Some(previous) = previous.take() {
                    commands.insert(name.clone(), previous);
                }
                (failed, commands.is_empty())
            } else {
                (None, false)
            };
            if empty {
                map.remove(&plugin);
            }
            failed
        } else {
            None
        };
        if let Some(failed) = failed {
            release_keys(lua, failed.into_keys());
        }
        return Err(error);
    }
    if let Some(previous) = previous {
        release_keys(lua, previous.into_keys());
    }
    Ok(())
}
