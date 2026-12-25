use crate::agent_errors::AgentApiError;
use crate::api::registry::release_keys;
use crate::api::util::command::{
    ArgumentCompletion, ArgumentCompletionNavigation, CommandEntry, CommandHandlerMap,
    PendingCommandMap,
};
use crate::api::util::ctx::LuaCtx;
use crate::api::util::lua_serde::{
    from_lua, from_lua_data, reject_unknown_callbacks, table_expected,
};
use crate::api::util::pair::{Pair, err_pair, try_pair};
use crate::orchestration::{PinnedCommandTarget, TrustedTarget, detached_outcome, services};
use crate::runtime::{command_depth, command_invocation};
use makima_commands::{
    ArgumentKind, CommandArguments, CommandContent, CompletionPolicy, PositionalArgument,
};
use makima_domain::LockExt;
use makima_lua_macro::lua_fn;
use mlua::{
    FromLua, Function, Lua, RegistryKey, Result as LuaResult, Table, UserDataRef, Value as LuaValue,
};
use serde::de::{self, IgnoredAny, Visitor};
use serde::{Deserialize, Deserializer};
use std::collections::HashSet;
use std::fmt;
use std::sync::Arc;

const TUI_ONLY_ERR: &str = "register_command: 'tui_only' must be a boolean";
const ARGUMENTS_ERR: &str = "register_command: 'arguments' must be an array of argument tables";
const ARGUMENT_NAME_ERR: &str = "register_command: argument 'name' must be a non-empty string";
const ARGUMENT_TYPE_ERR: &str =
    "register_command: argument 'type' must be string, integer, enum, file, directory, or model";
const ARGUMENT_ENUM_ERR: &str =
    "register_command: enum argument 'choices' must be a non-empty array of strings";
const CHOICES_NOT_ENUM_ERR: &str = "register_command: unknown argument field 'choices'";
const ARGUMENT_COMPLETION_ERR: &str =
    "register_command: argument 'completion' must be false, a policy string, or a table";
const COMPLETION_SOURCE_ERR: &str =
    "register_command: completion requires exactly one of 'items' or 'get_items'";
const COMPLETION_MODE_CONFLICT_ERR: &str =
    "register_command: argument completion accepts only one of 'mode' or 'policy'";
const NAVIGATION_ERR: &str = "register_command: completion navigation must be \"directory\"";
const POLICY_TRUE_ERR: &str =
    "register_command: argument completion policy must be false, disabled, replace, or extend";
const POLICY_NAME_ERR: &str =
    "register_command: argument completion policy must be disabled, replace, or extend";
const POLICY_TYPE_ERR: &str =
    "register_command: argument completion policy must be false or a string";
const NAME_EMPTY_ERR: &str = "register_command: name must be non-empty";
const HANDLER_REQUIRED_ERR: &str = "register_command: missing 'handler'";
const NOT_INITIALIZED_ERR: &str = "register_command: not initialized";
const COMMAND_SPEC_TYPE: &str = "command spec";
const RAW_KEY: &str = "raw";
const HANDLER_KEY: &str = "handler";
const ARGUMENTS_KEY: &str = "arguments";
const CHOICES_KEY: &str = "choices";
const COMPLETION_KEY: &str = "completion";
const ITEMS_KEY: &str = "items";
const GET_ITEMS_KEY: &str = "get_items";
const ON_HIGHLIGHT_KEY: &str = "on_highlight";
const ON_ACCEPT_KEY: &str = "on_accept";
const ON_CANCEL_KEY: &str = "on_cancel";
const COMPLETION_CALLBACK_KEYS: [&str; 4] = [
    GET_ITEMS_KEY,
    ON_HIGHLIGHT_KEY,
    ON_ACCEPT_KEY,
    ON_CANCEL_KEY,
];
const ENUM_TYPE: &str = "enum";
const DIRECTORY_NAVIGATION: &str = "directory";
const COMPLETION_MIGRATION: &str = "set 'completion' on each typed descriptor in 'arguments'";
const RAW_COMPLETION_NAME_ERR: &str =
    "register_command: raw argument 'completion' requires a non-empty 'name'";
const RAW_COMPLETION_MODE_ERR: &str =
    "register_command: raw argument completion has no defaults, so its mode must be \"replace\"";
const REMOVED_FIELDS: &[(&str, &str)] = &[
    ("nargs", "use typed descriptors in 'arguments'"),
    (
        "argument_hint",
        "hints come from 'arguments'; give a raw argument a 'name'",
    ),
    ("completion", COMPLETION_MIGRATION),
    ("argument_completion", COMPLETION_MIGRATION),
    ("completions", COMPLETION_MIGRATION),
];

#[derive(Deserialize)]
struct CommandSpecFields {
    name: String,
    #[serde(default)]
    description: String,
    tui_only: Option<bool>,
    #[serde(default)]
    images: bool,
    #[serde(default)]
    background: bool,
    #[serde(default)]
    wakes_agent: bool,
}

/// The `register_command` spec: data fields, the handler, and the typed
/// arguments with their completion callbacks.
pub(super) struct CommandSpec {
    fields: CommandSpecFields,
    handler: Function,
    arguments: Option<ArgumentsSpec>,
}

impl FromLua for CommandSpec {
    fn from_lua(value: LuaValue, lua: &Lua) -> LuaResult<Self> {
        let LuaValue::Table(spec) = &value else {
            return Err(table_expected(&value, COMMAND_SPEC_TYPE));
        };
        for (key, replacement) in REMOVED_FIELDS {
            if spec.contains_key(*key)? {
                return Err(mlua::Error::runtime(format!(
                    "register_command: unsupported field '{key}'; {replacement}"
                )));
            }
        }
        let handler = spec
            .get::<Option<Function>>(HANDLER_KEY)
            .ok()
            .flatten()
            .ok_or_else(|| mlua::Error::runtime(HANDLER_REQUIRED_ERR))?;
        let arguments = match spec.get::<LuaValue>(ARGUMENTS_KEY)? {
            LuaValue::Nil => None,
            arguments => Some(ArgumentsSpec::from_lua(arguments, lua)?),
        };
        Ok(Self {
            fields: from_lua_data(value)?,
            handler,
            arguments,
        })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawArguments {
    #[serde(rename = "raw")]
    _raw: bool,
    #[serde(default)]
    required: bool,
    name: Option<String>,
    #[serde(rename = "completion")]
    _completion: Option<IgnoredAny>,
}

/// `arguments`: `{ raw = true, required?, name?, completion? }` or a dense
/// list of descriptors.
enum ArgumentsSpec {
    Raw {
        required: bool,
        name: Option<Arc<str>>,
        completion: Option<CompletionSpec>,
    },
    Positional(Vec<ArgumentSpec>),
}

impl FromLua for ArgumentsSpec {
    fn from_lua(value: LuaValue, lua: &Lua) -> LuaResult<Self> {
        let LuaValue::Table(arguments) = &value else {
            return Err(mlua::Error::runtime(ARGUMENTS_ERR));
        };
        if arguments.get::<Option<bool>>(RAW_KEY)? == Some(true) {
            let completion = match arguments.get::<LuaValue>(COMPLETION_KEY)? {
                LuaValue::Nil => None,
                completion => Some(CompletionSpec::from_lua(completion, lua)?),
            };
            let raw: RawArguments =
                from_lua_data(value).map_err(|_| mlua::Error::runtime(ARGUMENTS_ERR))?;
            let name = raw.name.filter(|name| !name.is_empty()).map(Arc::from);
            if completion.is_some() && name.is_none() {
                return Err(mlua::Error::runtime(RAW_COMPLETION_NAME_ERR));
            }
            if completion
                .as_ref()
                .is_some_and(|completion| completion.policy != CompletionPolicy::Replace)
            {
                return Err(mlua::Error::runtime(RAW_COMPLETION_MODE_ERR));
            }
            return Ok(Self::Raw {
                required: raw.required,
                name,
                completion,
            });
        }
        let descriptors = dense_sequence_values::<LuaValue>(arguments, ARGUMENTS_ERR)?
            .into_iter()
            .map(|descriptor| ArgumentSpec::from_lua(descriptor, lua))
            .collect::<LuaResult<Vec<_>>>()?;
        let mut names = HashSet::new();
        if descriptors
            .iter()
            .any(|descriptor| !names.insert(descriptor.argument.name.as_ref()))
        {
            return Err(mlua::Error::runtime(ARGUMENT_NAME_ERR));
        }
        Ok(Self::Positional(descriptors))
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ArgumentFields {
    name: String,
    #[serde(rename = "type")]
    kind: String,
    #[serde(default)]
    optional: bool,
    #[serde(default)]
    variadic: bool,
    #[serde(rename = "choices")]
    _choices: Option<IgnoredAny>,
    #[serde(rename = "completion")]
    _completion: Option<IgnoredAny>,
}

struct ArgumentSpec {
    argument: PositionalArgument,
    completion: Option<CompletionSpec>,
}

impl FromLua for ArgumentSpec {
    fn from_lua(value: LuaValue, lua: &Lua) -> LuaResult<Self> {
        let LuaValue::Table(descriptor) = &value else {
            return Err(mlua::Error::runtime(ARGUMENTS_ERR));
        };
        let choices = match descriptor.get::<LuaValue>(CHOICES_KEY)? {
            LuaValue::Nil => None,
            LuaValue::Table(choices) => Some(
                dense_sequence_values::<String>(&choices, ARGUMENT_ENUM_ERR)
                    .map_err(|_| mlua::Error::runtime(ARGUMENT_ENUM_ERR))?,
            ),
            _ => return Err(mlua::Error::runtime(ARGUMENT_ENUM_ERR)),
        };
        let (completion, policy) = match descriptor.get::<LuaValue>(COMPLETION_KEY)? {
            completion @ LuaValue::Table(_) => {
                let completion = CompletionSpec::from_lua(completion, lua)?;
                let policy = completion.policy;
                (Some(completion), policy)
            }
            LuaValue::Nil => (None, CompletionPolicy::Default),
            policy @ (LuaValue::Boolean(false) | LuaValue::String(_)) => {
                (None, from_lua::<PolicySpec>(policy)?.0)
            }
            _ => return Err(mlua::Error::runtime(ARGUMENT_COMPLETION_ERR)),
        };
        reject_unknown_callbacks(descriptor.pairs(), &[])?;
        let fields: ArgumentFields = from_lua_data(value)?;
        if fields.name.is_empty() {
            return Err(mlua::Error::runtime(ARGUMENT_NAME_ERR));
        }
        let kind = match (fields.kind.as_str(), choices) {
            (ENUM_TYPE, Some(choices)) => {
                let mut unique = HashSet::new();
                if choices.is_empty() || choices.iter().any(|choice| !unique.insert(choice)) {
                    return Err(mlua::Error::runtime(ARGUMENT_ENUM_ERR));
                }
                ArgumentKind::Enum(choices.into_iter().map(Arc::<str>::from).collect())
            }
            (ENUM_TYPE, None) => return Err(mlua::Error::runtime(ARGUMENT_ENUM_ERR)),
            (kind, choices) => {
                let kind =
                    scalar_kind(kind).ok_or_else(|| mlua::Error::runtime(ARGUMENT_TYPE_ERR))?;
                if choices.is_some() {
                    return Err(mlua::Error::runtime(CHOICES_NOT_ENUM_ERR));
                }
                kind
            }
        };
        Ok(Self {
            argument: PositionalArgument {
                name: Arc::from(fields.name),
                kind,
                optional: fields.optional,
                variadic: fields.variadic,
                completion: policy,
            },
            completion,
        })
    }
}

fn scalar_kind(name: &str) -> Option<ArgumentKind> {
    match name {
        "string" => Some(ArgumentKind::String),
        "integer" => Some(ArgumentKind::Integer),
        "file" => Some(ArgumentKind::File),
        "directory" => Some(ArgumentKind::Directory),
        "model" => Some(ArgumentKind::Model),
        _ => None,
    }
}

/// A completion policy: `false`, `"disabled"`, `"replace"` or `"extend"`.
struct PolicySpec(CompletionPolicy);

impl<'de> Deserialize<'de> for PolicySpec {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(PolicyVisitor).map(Self)
    }
}

struct PolicyVisitor;

impl Visitor<'_> for PolicyVisitor {
    type Value = CompletionPolicy;

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str(POLICY_TYPE_ERR)
    }

    fn visit_bool<E: de::Error>(self, value: bool) -> Result<CompletionPolicy, E> {
        if value {
            return Err(E::custom(POLICY_TRUE_ERR));
        }
        Ok(CompletionPolicy::Disabled)
    }

    fn visit_str<E: de::Error>(self, value: &str) -> Result<CompletionPolicy, E> {
        match value {
            "disabled" => Ok(CompletionPolicy::Disabled),
            "replace" => Ok(CompletionPolicy::Replace),
            "extend" => Ok(CompletionPolicy::Extend),
            _ => Err(E::custom(POLICY_NAME_ERR)),
        }
    }

    fn visit_bytes<E: de::Error>(self, value: &[u8]) -> Result<CompletionPolicy, E> {
        self.visit_str(&String::from_utf8_lossy(value))
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CompletionFields {
    mode: Option<PolicySpec>,
    policy: Option<PolicySpec>,
    navigation: Option<String>,
    #[serde(rename = "items")]
    _items: Option<IgnoredAny>,
    #[serde(rename = "get_items")]
    _get_items: Option<IgnoredAny>,
    #[serde(rename = "on_highlight")]
    _on_highlight: Option<IgnoredAny>,
    #[serde(rename = "on_accept")]
    _on_accept: Option<IgnoredAny>,
    #[serde(rename = "on_cancel")]
    _on_cancel: Option<IgnoredAny>,
}

/// A completion provider table on a typed argument descriptor.
struct CompletionSpec {
    source: LuaValue,
    on_highlight: Option<Function>,
    on_accept: Option<Function>,
    on_cancel: Option<Function>,
    navigation: Option<ArgumentCompletionNavigation>,
    policy: CompletionPolicy,
}

impl FromLua for CompletionSpec {
    fn from_lua(value: LuaValue, _: &Lua) -> LuaResult<Self> {
        let LuaValue::Table(spec) = &value else {
            return Err(mlua::Error::runtime(ARGUMENT_COMPLETION_ERR));
        };
        let items = spec.get::<Option<Table>>(ITEMS_KEY)?;
        let get_items = spec.get::<Option<Function>>(GET_ITEMS_KEY)?;
        let source = match (items, get_items) {
            (Some(items), None) => LuaValue::Table(items),
            (None, Some(get_items)) => LuaValue::Function(get_items),
            _ => return Err(mlua::Error::runtime(COMPLETION_SOURCE_ERR)),
        };
        let on_highlight = spec.get(ON_HIGHLIGHT_KEY)?;
        let on_accept = spec.get(ON_ACCEPT_KEY)?;
        let on_cancel = spec.get(ON_CANCEL_KEY)?;
        reject_unknown_callbacks(spec.pairs(), &COMPLETION_CALLBACK_KEYS)?;
        let fields: CompletionFields = from_lua_data(value)?;
        let policy = match (fields.mode, fields.policy) {
            (Some(_), Some(_)) => return Err(mlua::Error::runtime(COMPLETION_MODE_CONFLICT_ERR)),
            (Some(PolicySpec(policy)), None) | (None, Some(PolicySpec(policy))) => policy,
            (None, None) => CompletionPolicy::Replace,
        };
        let navigation = match fields.navigation.as_deref() {
            None => None,
            Some(DIRECTORY_NAVIGATION) => Some(ArgumentCompletionNavigation::Directory),
            Some(_) => return Err(mlua::Error::runtime(NAVIGATION_ERR)),
        };
        Ok(Self {
            source,
            on_highlight,
            on_accept,
            on_cancel,
            navigation,
            policy,
        })
    }
}

impl CompletionSpec {
    fn register(self, lua: &Lua) -> LuaResult<ArgumentCompletion> {
        let mut staged = ArgumentCompletion {
            completion: lua.create_registry_value(self.source)?,
            on_highlight: None,
            on_accept: None,
            on_cancel: None,
            navigation: self.navigation,
        };
        let register = |function: Option<Function>| {
            function
                .map(|function| lua.create_registry_value(function))
                .transpose()
        };
        let result = (|| {
            staged.on_highlight = register(self.on_highlight)?;
            staged.on_accept = register(self.on_accept)?;
            staged.on_cancel = register(self.on_cancel)?;
            Ok(())
        })();
        if let Err(error) = result {
            release_keys(lua, staged.into_keys());
            return Err(error);
        }
        Ok(staged)
    }
}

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
///   images      (boolean)  Optional, default false. Accept images with the
///                          command. The handler gets them as `opts.images`, a
///                          list of `{ media_type, data }` that `Agent:send`
///                          takes as is. Otherwise a command with an image fails.
///   background  (boolean)  Optional, default false. Run the handler beside the
///                          session's other work, so that the next prompts do
///                          not wait for it. Closing the session stops it, and
///                          in SDK mode and ACP so does cancelling the prompt.
///                          Those two run one such command at a time and refuse
///                          another. The TUI has no such limit, and waits for
///                          no handler either way. Print waits for every one.
///   wakes_agent (boolean)   Optional, false by default. If true, the TUI wakes a
///                            dormant agent on screen first, so that `ctx`
///                            targets it. Without it the handler gets no `ctx`
///                            there. Waking can fail, and then the handler
///                            does not run.
///   arguments   (array)    Optional. A dense typed positional schema. Each
///                            descriptor has a unique non-empty `name` and a
///                            `type` of `string`, `integer`, `enum`, `file`,
///                            `directory`, or `model`. Enum descriptors also require a
///                            non-empty `choices` array of distinct strings.
///                            A `model` value is a selection:
///                            `provider/model-id` text (or a fuzzy query with no
///                            `/`), then its `key=value` options, either as the
///                            following tokens or in the brace form
///                            `provider/model-id{key=value,...}`. A model argument
///                            takes the option tokens after its model; as the last
///                            argument it takes every token left. A variadic model
///                            argument holds one selection per model, so
///                            `a/x b/y thinking=high` is two selections. The handler
///                            receives each selection in `opts.values`: a table
///                            `{provider, id, thinking, fast}` with absent fields
///                            nil, or `{query, thinking, fast}` when the text names
///                            no exact model. `fargs` keeps the raw tokens.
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
///                          A `name` describes the text in the usage hint,
///                          and a named raw argument may take a `completion`
///                          provider table, as a typed descriptor does. It has
///                          no defaults beneath it, so its `mode` can only be
///                          `"replace"`. Its callback receives the remainder
///                          as `args`, the word at the cursor as `arg`, and
///                          that word's position as `index`.
///   handler     (function) Required. Called as `handler(opts, ctx)` after the
///                          command arguments pass validation. `ctx` is a trusted
///                          invocation-scoped LuaCtx, or nil if the host has no
///                          agent target. `ctx:agent()` resolves its
///                          pinned agent; later focus changes do not retarget it.
///                          Retaining ctx does not extend its authority beyond
///                          the handler. Existing one-argument handlers still work.
///                          The command finishes when the handler returns, and
///                          fails with the handler's error if it raises. A
///                          string it returns is the command's reply: a notice
///                          in the TUI, the answer to the prompt elsewhere.
///                          `opts.args` is
///                          the outer-trimmed original argument remainder. It
///                          keeps inner whitespace and source quotes. For typed
///                          commands, `opts.fargs` is the decoded token array
///                          and `opts.values` is a name-keyed table. String,
///                          enum, file, and directory values are strings.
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
///                            and the command completion context.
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
    spec: CommandSpec,
) -> LuaResult<Pair<bool>> {
    if crate::runtime::in_delegated_tool(lua) {
        return Ok(err_pair(AgentApiError::DelegatedRegistration));
    }
    try_pair!(crate::runtime::validate_plugin_effect(lua));
    register_command_from_lua(lua, spec, plugin, pending)?;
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
/// starts on that agent's session. Only a `background` command needs the TUI,
/// because its reply has nowhere else to show. Inside another command's
/// handler the nested command shares that handler's invocation, so one that
/// needs more than its handler -- a model turn, a custom Markdown command,
/// `/compact`, a `background` command -- reports an error instead of
/// pretending it ran. Call it from a keybinding or an autocmd if you need
/// those. Only a trusted ctx (command, keymap, autocmd) can run commands;
/// delegated tool handlers cannot.
///
/// @param ctx LuaCtx? Trusted context naming the agent to run the command for. Required outside a command handler; a nested call shares its handler's invocation.
/// @param cmdline string Command line, e.g. `"/new"` or `"/cd ~/src"`.
/// @return (boolean|nil, string|nil, string|nil) `true` once the command ran, or nil and an error message if it is unknown, failed or cannot run here. Inside another command's handler the third value is the text the command replied with, if any: show it or return it, since nothing else does.
/// @example
/// -- /resume as an alias for the built-in session picker:
/// makima.api.register_command({
///   name = "/resume",
///   description = "Alias for /sessions",
///   tui_only = false,
///   handler = function(_, ctx)
///     local ok, err = makima.api.run_command(ctx, "/sessions")
///     if not ok then
///       makima.notify("could not run /sessions: " .. err)
///     end
///   end,
/// })
#[lua_fn]
pub(super) async fn run_command(
    lua: Lua,
    ctx: Option<UserDataRef<LuaCtx>>,
    cmdline: String,
) -> LuaResult<(Option<bool>, Option<String>, Option<String>)> {
    let (reply, error) = dispatch_command(lua, ctx, cmdline).await?;
    Ok((error.is_none().then_some(true), error, reply))
}

/// The command's reply, which many have none of, or an error.
async fn dispatch_command(
    lua: Lua,
    ctx: Option<UserDataRef<LuaCtx>>,
    cmdline: String,
) -> LuaResult<Pair<String>> {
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
        return Ok((try_pair!(detached_outcome(&cmdline, result)), None));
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
    Ok((None, None))
}

fn register_arguments(
    lua: &Lua,
    arguments: Option<ArgumentsSpec>,
) -> LuaResult<(CommandArguments, Vec<Option<ArgumentCompletion>>)> {
    let descriptors = match arguments {
        None => Vec::new(),
        Some(ArgumentsSpec::Raw {
            required,
            name,
            completion,
        }) => {
            let completion = completion.map(|spec| spec.register(lua)).transpose()?;
            return Ok((
                CommandArguments::Raw { required, name },
                completion.into_iter().map(Some).collect(),
            ));
        }
        Some(ArgumentsSpec::Positional(descriptors)) => descriptors,
    };
    let mut parsed = Vec::with_capacity(descriptors.len());
    let mut completions = Vec::with_capacity(descriptors.len());
    for descriptor in descriptors {
        match descriptor
            .completion
            .map(|spec| spec.register(lua))
            .transpose()
        {
            Ok(completion) => completions.push(completion),
            Err(error) => {
                release_completions(lua, completions);
                return Err(error);
            }
        }
        parsed.push(descriptor.argument);
    }
    Ok((CommandArguments::Positional(parsed.into()), completions))
}

fn release_completions(lua: &Lua, completions: Vec<Option<ArgumentCompletion>>) {
    for completion in completions.into_iter().flatten() {
        release_keys(lua, completion.into_keys());
    }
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

pub(super) fn register_command_from_lua(
    lua: &Lua,
    spec: CommandSpec,
    plugin: Arc<str>,
    pending: PendingCommandMap,
) -> LuaResult<()> {
    let CommandSpec {
        fields,
        handler,
        arguments,
    } = spec;
    let mut name = fields.name;
    if name.is_empty() {
        return Err(mlua::Error::runtime(NAME_EMPTY_ERR));
    }
    if !name.starts_with('/') {
        name.insert(0, '/');
    }
    let tui_only = fields
        .tui_only
        .ok_or_else(|| mlua::Error::runtime(TUI_ONLY_ERR))?;
    if lua.app_data_ref::<CommandHandlerMap>().is_none() {
        return Err(mlua::Error::runtime(NOT_INITIALIZED_ERR));
    }
    let (arguments, argument_completions) = register_arguments(lua, arguments)?;
    let handler_key: RegistryKey = match lua.create_registry_value(handler) {
        Ok(key) => key,
        Err(error) => {
            release_completions(lua, argument_completions);
            return Err(error);
        }
    };
    let description = fields.description;
    let name: Arc<str> = Arc::from(name.as_str());
    let description: Arc<str> = Arc::from(description.as_str());

    let entry = CommandEntry {
        generation: crate::runtime::next_command_generation(),
        handler: handler_key,
        description,
        arguments,
        tui_only,
        images: fields.images,
        background: fields.background,
        wakes_agent: fields.wakes_agent,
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
