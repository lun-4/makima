//! Renders the Lua API reference and the builtin `makima-plugin-dev` skill
//! straight from `api_docs()` at runtime, so no generated files live in the
//! repo. `makima-docgen` calls [`site_page`] for the website; the plugin
//! `require()` sandbox serves [`virtual_module`] to the skill plugin.

use mlua::{Lua, Table};

use crate::bundle::Bundle;
use crate::docs::{DocKind, FnDoc, ModuleDoc, api_docs};
use crate::plugin_permissions::Permission;

const SKILL_MODULE: &str = "plugin_dev";
const REFERENCE_MODULE: &str = "plugin_dev_reference";

const NAME: &str = "makima-plugin-dev";
const DESCRIPTION: &str = "Write or modify makima plugins or init.lua config in Lua: custom tools, slash commands, keymaps, UI. Authoring guide, real example, indexed makima Lua API reference. Load before any makima plugin work.";
const REFERENCE_PLACEHOLDER: &str = "__MAKIMA_REFERENCE_PATH__";

const EXAMPLE_PLUGIN: &str = "glob";
const EXAMPLE_FILE: &str = "init.lua";
const HELPERS_PLUGIN: &str = "lib";
const HELPERS_DIR: &str = "lib/makima";

const PERMISSIONS_ANCHOR: &str = "plugin-permissions";
const REFERENCE_URL: &str = "/docs/lua-api/";

/// Generated from [`Permission::ALL`] so the reference can never drift from
/// the real gate set. `anchored` adds the explicit heading id for the site;
/// the skill copy stays plain markdown.
fn permissions_section(anchored: bool) -> String {
    const TEMPLATE: &str = r#"## Permissions and plugin.toml{ANCHOR}

Sensitive APIs are gated per plugin file; every gated function's entry in
this reference names the permission it needs. The permissions are: {NAMES}.
A gated call without its permission raises
`permission denied: '<name>' not granted for this plugin`.

Grants come from a `plugin.toml` next to the Lua file (for
`~/.config/makima/init.lua` that is `~/.config/makima/plugin.toml`):

```toml
[permissions]
{KEYS}```

The rules:

- No `plugin.toml` at all: every permission is denied, and makima logs a
  warning at load time.
- `plugin.toml` exists: permissions default to granted; set a key to
  `false` to revoke it. An empty file grants everything.
- Invalid TOML, an unknown key under `[permissions]` or a value that is not
  a boolean: everything denied, with a warning in the log.
"#;
    let keys: Vec<&'static str> = Permission::ALL.iter().map(|p| p.manifest_key()).collect();
    let anchor = if anchored {
        format!(" {{#{PERMISSIONS_ANCHOR}}}")
    } else {
        String::new()
    };
    let names = keys
        .iter()
        .map(|k| format!("`{k}`"))
        .collect::<Vec<_>>()
        .join(", ");
    let table_keys = keys
        .iter()
        .map(|k| format!("{k} = true\n"))
        .collect::<String>();
    TEMPLATE
        .replace("{ANCHOR}", &anchor)
        .replace("{NAMES}", &names)
        .replace("{KEYS}", &table_keys)
}

const GUIDE: &str = r#"# Writing makima plugins

Makima plugins are plain Lua files (Luau) that run inside makima. A plugin can
register tools the LLM calls, slash commands, keymaps, prompts, and
custom UI. Everything lives under the global `makima` table. The full API
reference is at the end of this document.

## Where plugin code goes

Plugins live in the makima config dir. There are two of them, same layout:

- `~/.config/makima/` - global, every project
- `<project>/.makima/` - this project only

```
init.lua        the only file makima runs; require()s plugins, calls makima.setup()
lua/<name>.lua  plugin modules, loaded by require("<name>")
plugin.toml     permission grants for every Lua file in the dir
```

Nothing under `lua/` loads on its own. A module name is its path under `lua/`
without the extension: `lua/browser.lua` is `require("browser")`,
`lua/acme/tools.lua` is `require("acme.tools")`. `require` is sandboxed to
that directory, you cannot reach files outside it.

## Creating a plugin

1. Write the code in `~/.config/makima/lua/<name>.lua`. The `makima` global is
   already there, nothing to import. For a project-only plugin use
   `<project>/.makima/` here and in every step below.

```lua
makima.api.register_tool({
  name = "hello",
  description = "Say hello to a name.",
  parameters = { type = "object", properties = { name = { type = "string" } }, required = { "name" } },
  handler = function(args)
    return { llm_output = "hello " .. args.name }
  end,
})
```

2. Load it from `~/.config/makima/init.lua`, creating that file if missing:

```lua
require("hello")
```

3. Grant the permissions it needs in `~/.config/makima/plugin.toml`, creating
   that file if missing. Without the file every gated call is denied.

```toml
[permissions]
fs_read = true
run = true
```

4. Run `/reload`, then read the log as described below, to see that it loaded
   and what it printed.

Leave `makima.api.register_options` to bundled plugins: makima rejects a
`plugins.<name>` table for a plugin it does not ship, and startup fails. Keep
settings in a local table, or export a `setup(opts)` function `init.lua` calls.

{PERMISSIONS}

## The plugin ctx

`init.lua` receives a ctx as `...`: a handle that stands for your config's
authority. Give each plugin its own part of it with `with_name`, and pass it
in through a `setup` function:

```lua
-- ~/.config/makima/init.lua
local ctx = ...
require("acme").setup(ctx:with_name("acme"))
```

APIs that act for a plugin take its ctx:

- `makima.credentials.open(ctx, key)` opens a credential store only that ctx
  reaches. Stores under `ctx:with_name("acme")` never meet another name's.
- `makima.api.register_provider(ctx, spec)` registers a provider whose
  callbacks get a ctx made from yours, with `id`, `send` and `credentials`.
- `ctx.send` is `makima.net.send` with default timeouts, usable while
  `init.lua` runs. They come from `MAKIMA_NET_TIMEOUT_SECS` (default 30
  seconds), because `[provider]` config does not exist yet at that point.

Do not pass a ctx through `require`: a module runs once, so only the first
caller's ctx would count.

## Development loop

`/reload` rebuilds plugins and config in place, no restart needed. Until it
runs, an edited plugin is still the old one. If the new config does not load,
the old plugins keep running and a notice says what is wrong.

In the TUI all sessions of a makima share one set of plugins, so a Lua variable
is the same in each of them. Keep what belongs to one session under its id, or
in `makima.state`. A thread of the ukai daemon loads the plugins for itself.
`makima.session.live()` and `makima.ui.session_views()` cover all sessions, and
`makima.session.notify` reaches each one. `makima.ui.agent_views()` lists the
agents of one session.

To debug, add `makima.log.info|warn|error(...)` calls. They write to `makima.log`
in the dir `makima.env.logs_dir()` returns (Linux: `~/.local/logs/makima/`). The
log keeps `info` and above. Set `MAKIMA_LOG=debug` to also keep `makima.log.debug`,
or `MAKIMA_LOG=makima_lua=trace` to narrow it to one target. When a backtrace comes
out useless, start makima with `--no-jit`: plugins then run on the interpreter,
with full debug info.

{AGENT_NOTES}## Conventions

- Fallible runtime calls return a `(value, err)` pair; check `err` before using `value`.
- Tool handlers report failures with `{ llm_output = "error: ...", is_error = true }`, not by raising.
- The model picks tools by reading `description`, so state precisely what the tool does and when to use it.
- Reusable helpers ship with makima; see "Shared helper modules" in the API reference.

## Agent context and lifetime

Tool handlers receive `handler(input, ctx)`. Slash-command handlers receive `handler(opts, ctx)`. Keymap callbacks receive `callback(nil, ctx)`. A command or keymap context can be nil when the host has no agent target. Callbacks may omit the second argument.

`ctx:agent()` resolves the invocation's agent. A tool context refers to the executing agent, not UI focus. A trusted command context pins its target. A keymap context is pinned to the agent selected when the key was pressed, so later focus changes do not retarget it. If the pinned agent closes, the context keeps its plugin authority: `makima.agent.root`, `list` and `get` still work, and only calls that address the closed agent, such as `ctx:agent()` or `spawn` under it, fail. `makima.ui.focused_agent()` resolves the agent that has UI focus at call time as a visibility-only reference; pass it to `makima.agent.get(ctx, ref)` for control. `agent:defer_close(ctx)` registers authorized host-held cleanup at callback exit, including cancellation. Context authority expires when its invocation ends or is cancelled, or when its plugin generation is revoked. Storing a context for a later handler does not extend that authority.

In a tool handler, `ctx:model()` reads the selection admitted for the executing turn. `agent:config(ctx).model` reads the agent's committed selection. These can differ after a configuration update while the turn is running. Both selections contain `spec`, `thinking`, and `fast`; descriptive model metadata is separate. `ctx:mode()` and `agent:config(ctx).mode` differ the same way.

`Agent` handles do not close their agents when garbage-collected. Children outlive the turn that spawned them; [Agent work](/docs/agent-work/#cancellation) defines which cancellations and closes reach them. `AgentSubscription` handles, from the `Agent:on_*` aliases for an agent-filtered autocmd, do not unsubscribe when garbage-collected. A subscription requires trusted authority; delegated tool handlers cannot register one. Call `subscription:close()` to revoke future deliveries and cancel active handlers. Plugin unload also revokes registrations. Delegated tool handlers cannot enter the trusted `makima.api.run_command()` route. They also cannot register commands, keymaps, autocmds, completion sources, expanders, usage callbacks, notify handlers, slots, timers, or deferred callbacks, because those later run with host authority. Mutators of the global mode registry, such as `makima.api.mode.define`, refuse them as well, and session mutators accept only the tool's own session. Callbacks a delegated tool fires, such as autocmds from `exec_autocmds`, run with the same delegated restrictions. These checks confine what a delegated invocation can register. They do not sandbox the plugin's own code, which other callbacks of the same plugin can still call.

`Agent:send(ctx, message, { when = ... })` is the one way to start a turn with a message, and returns the ticket of the turn that carries it. `when = "idle"` requires an idle agent, `"queue"` queues a distinct FIFO turn, and `"join"` uses the shared [message queue](/docs/agent-work/#messages-and-turns): it starts work or joins compatible work. Wait for the result with `ticket:wait(ctx, { timeout })`; a timeout stops the wait, not the turn. `Agent:resend(ctx, turn_id)` starts a turn without a message: it [sends the last request again](/docs/agent-work/#resend). `resend_turn` in `Agent:status(ctx)` names the turn to pass, and is nil while no resend is possible.

### Focused-agent UI

UI agent actions keep the target selected when the action starts. `makima.session.*` retains session scope. See [Agent work](/docs/agent-work/#focused-controls) for shared input, working directories, closed targets, and pending-message controls.

### Roots in other frontends

Print, SDK and ACP roots are managed agents in the same graph as the TUI, so every `Agent` operation, including child spawn, works the same way there. Root model, mode and working-directory changes go through the session coordinator in all three. SDK and ACP persist them with the session; print applies them and saves nothing. Concurrent ACP root prompts are rejected.

The [Lua API reference](/docs/lua-api/) defines the method signatures and returned fields. The Context concepts page describes model context windows, not Lua invocation authority.

## Prompts

Every word that tells an agent how to work comes from a plugin. The bundled
`prompts` plugin registers three templates: `system` for the root agent, and
`research` and `general` for subagents. A template is text with `{{slot}}`
markers, and `{{instructions}}` where the project instructions go.

Add to a slot of the templates that have it:

```lua
makima.api.register_prompt_hint({ slot = "tool_usage", content = "- Prefer **rg** over grep." })
makima.api.set_prompt({ slot = "tone", content = "- Answer in one short paragraph." })
```

A `many` slot takes every hint, a `single` slot takes the last `set_prompt`.
A hint may come before the template it is for: makima matches them when it
builds a prompt, and logs a hint that names a template without its slot.

Bring your own template, and make it the root agent's:

```lua
makima.api.register_prompt_template({
  name = "reviewer",
  default = true,
  text = "You review code and never change it.\n\n# Tools\n{{tool_usage}}\n{{instructions}}",
  slots = { { name = "tool_usage", kind = "many" } },
})
```

Your default wins over the bundled one. A subagent gets a template by name
with `makima.agent.system_prompt(ctx, { prompt_id = "reviewer" })`. A name
that another plugin holds is an error, and a template goes away with its
plugin.

A session keeps the text of its templates. When you edit or remove one, a
session that started with it keeps the old text until `/reload-context`. If
no default template is left because a plugin failed to load, makima shows the
error and starts no turn: the agent would work without its instructions.

The host also sends a few short texts at moments it picks itself, such as the
environment before the project instructions. Plugins give them with
`makima.api.register_prompt_text`, and where one is missing makima sends
nothing. [`makima prompt`](/docs/cli/#makima-prompt) shows a prompt as the
agent gets it.

## A complete real example

The bundled `glob` tool, verbatim: schema, header and restore hooks, error
handling, LLM output truncation, collapsible UI view. It is a bundled plugin,
so it opens with `register_options`, which your own plugin skips:

```lua
"#;

/// Everything that only makes sense to the agent lives here, so the website
/// page reads like a page and not like someone else's instructions. The blank
/// line at the end belongs to the block: the slot sits flush against the next
/// heading, so leaving it out leaves no hole.
const AGENT_NOTES: &str = r#"## Notes for the agent

- Never write a plugin into makima's own source tree. The `plugins/` directory
  of the makima repo holds the plugins that ship with makima, compiled into the
  binary, so a file dropped there does nothing until makima is rebuilt. That
  holds even when the project you have open is a makima checkout.
- The config dir sits outside the project, but it is an ordinary directory:
  create files there with the normal write and edit tools.
- You cannot run slash commands or restart makima, so ask the user to run
  `/reload` and to reproduce the problem, then read the log yourself.

"#;

const HEADER: &str = r#"# Lua API

Makima plugins are plain Lua files. Everything a plugin can touch lives under
one global table: `makima`. This reference documents every module, function,
and method. It is generated straight from the source code by `makima-docgen`.
For where plugin files live and how to load them, read the
[Plugins guide](/docs/plugins/) first.

The API tries to mirror Neovim as much as possible (`makima.fs`, `makima.uv`,
`makima.treesitter`, `makima.keymap`, `makima.base64`), signatures are kept identical
so code can be copy-pasted between the two without too many modifications.

Plugins run compiled to native code (Luau JIT). If you are debugging a
plugin and want full backtraces, start makima with `--no-jit`: it runs your
Lua on the interpreter with complete debug info instead.

A small plugin looks like this:

```lua
makima.api.register_command({
  name = "greet",
  description = "Say hello from Lua",
  tui_only = false,
  handler = function()
    makima.notify("hello from a plugin!")
  end,
})
```

## How to read this reference

Signatures use Neovim notation: `{path}` is a required argument, `{opts?}`
is optional, and `{...}` is variadic.

One convention to remember: fallible runtime operations return a
`(value, err)` pair instead of throwing. Check `err` before using `value`:

```lua
local text, err = makima.fs.read("config.json")
if err then
  makima.log.error("read failed: " .. err)
  return
end
```

Lua errors are reserved for programmer mistakes, like passing a number where
a string belongs.

{PERMISSIONS}
"#;

const COMPACT_HEADER: &str = r#"# Lua API

Every module, function, and method, generated from source.

The API mirrors Neovim where possible (`makima.fs`, `makima.uv`, `makima.treesitter`,
`makima.keymap`, `makima.base64`); signatures are identical so code can be
copy-pasted between the two.

Signatures use Neovim notation: `{path}` is required, `{opts?}` is optional,
`{...}` is variadic. Lua errors are reserved for programmer mistakes, like
passing a number where a string belongs.
"#;

const HELPERS_INTRO: &str = "## Shared helper modules\n\nThese ship inside makima; `require` them from any plugin. Small modules are\nshown as full source, larger ones as their public interface.\n\n";

const FULL_SOURCE_MAX_BYTES: usize = 1024;

/// One guide for both readers, so the skill and the website cannot drift.
/// The caller fills the two slots that differ: permission rules spelled out
/// for the skill and linked for the site, and the agent-only notes.
fn guide(bundle: Bundle, permissions: &str, agent_notes: &str) -> String {
    let body = GUIDE
        .replace("{PERMISSIONS}", permissions)
        .replace("{AGENT_NOTES}", agent_notes);
    let example = bundle
        .file(EXAMPLE_PLUGIN, EXAMPLE_FILE)
        .unwrap_or_default();
    format!("{body}{example}```\n")
}

/// The skill carries the guide, example, and a line-numbered index into
/// {reference}; the skill plugin writes the full reference to disk so the
/// model reads only the sections it needs.
fn skill_content(bundle: Bundle, reference: &str) -> String {
    format!(
        "{guide}\n# Full API reference\n\n\
         The complete Lua API reference - every function with parameters, return\n\
         values, and examples, plus shared helper module sources - is on disk at:\n\n\
         `{REFERENCE_PLACEHOLDER}`\n\n\
         The index below maps every function to its line in that file. Before using\n\
         a function you are not certain about, read its section (read tool with\n\
         offset = line number) or grep the file for its name. Never guess a\n\
         signature or parameter table from the index alone.\n\n\
         Signatures use Neovim notation: `{{path}}` is required, `{{opts?}}` is\n\
         optional, `{{...}}` is variadic.\n{}",
        reference_index(reference),
        guide = guide(bundle, permissions_section(false).trim_end(), AGENT_NOTES),
    )
}

/// Rust-backed `require()` modules: the skill plugin loads the builtin
/// `makima-plugin-dev` skill from here instead of generated files on disk.
/// Rendering repeats per runtime, but Lua's `loaded` table caches the result
/// and the cost is a one-shot string build at plugin load.
pub(crate) fn virtual_module(
    lua: &Lua,
    modname: &str,
    bundle: Bundle,
) -> Option<mlua::Result<Table>> {
    if modname != SKILL_MODULE && modname != REFERENCE_MODULE {
        return None;
    }
    let build = || {
        let table = lua.create_table()?;
        if modname == SKILL_MODULE {
            table.set("name", NAME)?;
            table.set("description", DESCRIPTION)?;
            table.set("reference_placeholder", REFERENCE_PLACEHOLDER)?;
            table.set("content", skill_content(bundle, &reference(bundle)))?;
        } else {
            table.set("content", reference(bundle))?;
        }
        Ok(table)
    };
    Some(build())
}

/// The body of the website's "Lua API" page: full render with anchors and
/// an overview table, plus the shared helper modules.
pub fn site_page(bundle: Bundle) -> String {
    format!("{}\n{}", render(false), helpers_section(bundle))
}

/// The body of the website's "Plugins" page: the guide the skill hands the
/// model, with the permission rules linked instead of copied.
pub fn guide_page(bundle: Bundle) -> String {
    let permissions = format!(
        "## Permissions and plugin.toml\n\n\
         Sensitive APIs are gated per plugin file, and a plugin without a\n\
         `plugin.toml` next to it gets nothing. The gates and the file format are\n\
         in [the reference]({REFERENCE_URL}#{PERMISSIONS_ANCHOR})."
    );
    format!(
        "{}\n## Full API reference\n\n\
         Every module, function, and method is in the [Lua API reference]({REFERENCE_URL}).\n\
         The agent gets the same document on disk through the builtin\n\
         `makima-plugin-dev` skill, so asking it to write a plugin for you works\n\
         without pasting any of this.\n",
        guide(bundle, &permissions, ""),
    )
}

/// The full API reference plus the shared helper modules: the exact document
/// the skill plugin writes to disk.
fn reference(bundle: Bundle) -> String {
    format!("{}\n---\n\n{}", render(true), helpers_section(bundle))
}

/// Index of {reference}: every `##`/`###` heading with its 1-based line
/// number, plus a first-sentence summary for functions and helper modules.
fn reference_index(reference: &str) -> String {
    let lines: Vec<&str> = reference.lines().collect();
    let mut out = String::new();
    for (i, line) in lines.iter().enumerate() {
        if let Some(sig) = line.strip_prefix("### ") {
            let summary = index_summary(&lines[i + 1..]);
            out.push_str(&format!("- L{} {sig}{summary}\n", i + 1));
        } else if let Some(module) = line.strip_prefix("## ") {
            out.push_str(&format!("\n## {module} - L{}\n", i + 1));
        }
    }
    out
}

fn index_summary(rest: &[&str]) -> String {
    let mut it = rest.iter().map(|l| l.trim()).filter(|l| !l.is_empty());
    let first = match it.next() {
        Some(l) if l.starts_with("```") => match it.next().and_then(|l| l.strip_prefix("-- ")) {
            Some(comment) => comment,
            None => return String::new(),
        },
        Some(l) if !l.starts_with('#') && !l.starts_with("**") => l,
        _ => return String::new(),
    };
    format!(" - {}", first_sentence(first))
}

fn is_public_fn(line: &str) -> bool {
    line.strip_prefix("function ")
        .and_then(|rest| rest.split_once(['.', ':']))
        .and_then(|(_, method)| method.chars().next())
        .is_some_and(|c| c != '_')
}

fn is_export(line: &str) -> bool {
    let Some((lhs, rhs)) = line.split_once(" = ") else {
        return false;
    };
    if rhs.is_empty() || rhs.ends_with('{') {
        return false;
    }
    let Some((table, field)) = lhs.split_once('.') else {
        return false;
    };
    let ident = |s: &str| {
        let mut chars = s.chars();
        chars.next().is_some_and(|c| c.is_ascii_alphabetic())
            && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
    };
    ident(table) && ident(field)
}

fn skeleton(src: &str) -> String {
    fn flush(out: &mut String, pending: &mut Vec<&str>) {
        for line in pending.drain(..) {
            out.push_str(line);
            out.push('\n');
        }
    }
    let mut out = String::new();
    let mut pending: Vec<&str> = Vec::new();
    let mut leading = true;
    for line in src.lines() {
        if line.starts_with("--") {
            pending.push(line);
            continue;
        }
        if leading {
            flush(&mut out, &mut pending);
            leading = false;
        }
        if is_public_fn(line) || is_export(line) {
            if !pending.is_empty() && !out.is_empty() {
                out.push('\n');
            }
            flush(&mut out, &mut pending);
            out.push_str(line);
            out.push('\n');
        } else {
            pending.clear();
        }
    }
    out
}

fn helpers(bundle: Bundle) -> Vec<(String, &'static str)> {
    let mut helpers: Vec<(String, &'static str)> = bundle
        .plugin(HELPERS_PLUGIN)
        .and_then(|lib| lib.get_dir(HELPERS_DIR))
        .into_iter()
        .flat_map(|makima| makima.files())
        .filter_map(|file| {
            let path = file.path();
            let stem = path.file_stem()?.to_str()?;
            (path.extension()? == "lua")
                .then(|| (format!("makima.{stem}"), file.contents_utf8().unwrap()))
        })
        .collect();
    helpers.sort();
    helpers
}

fn helpers_section(bundle: Bundle) -> String {
    let mut out = String::from(HELPERS_INTRO);
    for (name, src) in helpers(bundle) {
        let body = if src.len() <= FULL_SOURCE_MAX_BYTES {
            src.to_owned()
        } else {
            skeleton(src)
        };
        out.push_str(&format!(
            "### `require(\"{name}\")`\n\n```lua\n{body}```\n\n"
        ));
    }
    out
}

fn slug(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        if c.is_ascii_alphanumeric() || c == '_' {
            out.push(c);
        } else if !out.ends_with('-') && !out.is_empty() {
            out.push('-');
        }
    }
    out.trim_end_matches('-').to_owned()
}

fn instance_name(module: &ModuleDoc) -> &'static str {
    module.name.rsplit('.').next().unwrap_or(module.name)
}

fn first_sentence(desc: &str) -> &str {
    let first_line = desc.lines().next().unwrap_or_default();
    match first_line.find(". ") {
        Some(i) => &first_line[..=i],
        None => first_line,
    }
}

type ClassLinks = Vec<(&'static str, String)>;

fn class_links() -> ClassLinks {
    let mut links = ClassLinks::new();
    for module in api_docs() {
        if module.kind == DocKind::Class && !links.iter().any(|(n, _)| *n == module.name) {
            let id = slug(module.name);
            links.push((module.name, id.clone()));
            links.push((instance_name(module), id));
        }
    }
    links
}

fn link_ty(ty: &str, classes: &ClassLinks) -> String {
    let base = ty
        .trim_end_matches("|nil")
        .trim_end_matches('?')
        .trim_end_matches("[]");
    match classes.iter().find(|(name, _)| *name == base) {
        Some((_, id)) => format!("[`{ty}`](#{id})"),
        None => format!("`{ty}`"),
    }
}

fn format_returns(returns: &str, classes: &ClassLinks) -> String {
    let Some((types, desc)) = returns
        .strip_prefix('(')
        .and_then(|rest| rest.split_once(')'))
    else {
        return returns.to_owned();
    };
    let types = types
        .split(", ")
        .map(|ty| link_ty(ty, classes))
        .collect::<Vec<_>>()
        .join(", ");
    format!("({types}){desc}")
}

fn field_item(text: &str) -> Option<String> {
    let rest = text.strip_prefix("- ").unwrap_or(text);
    let (name, rest) = match rest.strip_prefix('`') {
        Some(r) => r.split_once('`')?,
        None => {
            let end = rest.find(|c: char| !c.is_ascii_alphanumeric() && c != '_')?;
            if end == 0 {
                return None;
            }
            rest.split_at(end)
        }
    };
    let (ty, desc) = rest
        .strip_prefix(' ')?
        .trim_start()
        .strip_prefix('(')?
        .split_once(')')?;
    if ty.is_empty() || ty.contains('(') {
        return None;
    }
    let desc = match desc.chars().next() {
        None => "",
        Some(' ') => {
            let d = desc.trim_start();
            d.strip_prefix("- ").map_or(d, str::trim_start)
        }
        Some(':') => desc[1..].trim_start(),
        _ => return None,
    };
    Some(format!("`{name}` (`{ty}`) {desc}"))
}

fn push_fields_block(out: &mut String, block: &str) {
    let mut levels: Vec<usize> = Vec::new();
    for raw in block.lines() {
        let line = raw.strip_prefix("  ").unwrap_or(raw);
        let text = line.trim_start();
        if text.is_empty() {
            continue;
        }
        let indent = line.len() - text.len();
        if let Some(item) = field_item(text) {
            while levels.last().is_some_and(|&i| i > indent) {
                levels.pop();
            }
            if levels.last() != Some(&indent) {
                levels.push(indent);
            }
            out.push_str(&format!("{}- {item}\n", "  ".repeat(levels.len())));
        } else if levels.last().is_some_and(|&i| indent > i) {
            out.push_str(&format!("{}{text}\n", "  ".repeat(levels.len() + 1)));
        } else {
            levels.clear();
            out.push_str(&format!("\n  {text}\n\n"));
        }
    }
}

fn push_fn(out: &mut String, module: &ModuleDoc, f: &FnDoc, classes: &ClassLinks, compact: bool) {
    let (owner, sep) = match module.kind {
        DocKind::Table => (module.name, '.'),
        DocKind::Class => (instance_name(module), ':'),
    };
    let sig = format!("{owner}{sep}{}({})", f.name, f.args);
    if compact {
        out.push_str(&format!("### `{sig}`\n\n"));
    } else {
        let title = format!("{owner}{sep}{}()", f.name);
        let id = slug(&title);
        out.push_str(&format!(
            "### `{title}` {{#{id}}}\n\n```lua\n{sig}\n```\n\n"
        ));
    }
    if !f.desc.is_empty() {
        out.push_str(f.desc);
        out.push_str("\n\n");
    }
    if let Some(guard) = f.guard {
        if compact {
            out.push_str(&format!("Requires the `{guard}` plugin permission.\n\n"));
        } else {
            out.push_str(&format!(
                "Requires the `{guard}` [plugin permission](#{PERMISSIONS_ANCHOR}).\n\n"
            ));
        }
    }
    if !f.params.is_empty() {
        out.push_str("**Parameters:**\n\n");
        for p in f.params {
            let (first, rest) = p.desc.split_once('\n').unwrap_or((p.desc, ""));
            out.push_str(&format!(
                "- `{}` ({}) {first}\n",
                p.name,
                link_ty(p.ty, classes)
            ));
            push_fields_block(out, rest);
        }
        out.push('\n');
    }
    if !f.returns.is_empty() {
        out.push_str(&format!(
            "**Returns:** {}\n\n",
            format_returns(f.returns, classes)
        ));
    }
    if !f.example.is_empty() {
        out.push_str(&format!("**Example:**\n\n```lua\n{}\n```\n\n", f.example));
    }
}

fn render(compact: bool) -> String {
    let mut merged: Vec<(&str, Vec<&'static ModuleDoc>)> = Vec::new();
    for module in api_docs() {
        match merged.iter_mut().find(|(name, _)| *name == module.name) {
            Some((_, modules)) => modules.push(module),
            None => merged.push((module.name, vec![module])),
        }
    }

    let classes = if compact {
        ClassLinks::new()
    } else {
        class_links()
    };
    let mut out = if compact {
        String::from(COMPACT_HEADER)
    } else {
        HEADER.replace("{PERMISSIONS}", permissions_section(true).trim_end())
    };

    if !compact {
        out.push_str("\n## Overview\n\n| Module | What it is for |\n| --- | --- |\n");
        for (name, modules) in &merged {
            let desc = modules
                .iter()
                .map(|m| first_sentence(m.desc))
                .find(|d| !d.is_empty())
                .unwrap_or_default();
            out.push_str(&format!("| [`{name}`](#{}) | {desc} |\n", slug(name)));
        }
    }

    for (name, modules) in merged {
        if compact {
            out.push_str(&format!("\n## {name}\n\n"));
        } else {
            out.push_str(&format!("\n## {name} {{#{}}}\n\n", slug(name)));
        }
        for module in &modules {
            if !module.desc.is_empty() {
                out.push_str(module.desc);
                out.push_str("\n\n");
            }
        }
        for module in &modules {
            for f in module.fns {
                if !compact {
                    out.push_str("---\n\n");
                }
                push_fn(&mut out, module, f, &classes, compact);
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use crate::bundle::BUNDLE;

    use super::{
        AGENT_NOTES, PERMISSIONS_ANCHOR, REFERENCE_URL, guide_page, reference, reference_index,
        site_page, skeleton, skill_content,
    };

    const AGENT_VOICE: &str = "ask the user";

    const MODULE: &str = "-- Header line one.\n-- Header line two.\nlocal M = {}\nM.__index = M\nM.CONST = \"x\"\nM.specs = {\n  a = 1,\n}\nlocal function private()\nend\n-- Doc for pub.\nfunction M.pub(a, b)\n  local inner = 1\nend\nfunction M:_hidden()\nend\nfunction M:method()\nend\nreturn M\n";

    #[test]
    fn skeleton_keeps_public_surface_only() {
        let expected = "-- Header line one.\n-- Header line two.\nM.CONST = \"x\"\n\n-- Doc for pub.\nfunction M.pub(a, b)\nfunction M:method()\n";
        assert_eq!(skeleton(MODULE), expected);
    }

    #[test]
    fn reference_index_lists_headings_with_line_numbers() {
        let reference = "# Lua API\n\n## makima.api\n\nModule desc.\n\n\
            ### `makima.api.register_tool({spec})`\n\nRegister a tool. More text.\n\n\
            ### `makima.api.bare()`\n\n**Parameters:**\n\n\
            ## Shared helper modules\n\n### `require(\"makima.color\")`\n\n\
            ```lua\n-- Terminal colors helper.\nlocal M = {}\n```\n";
        let expected = "\n## makima.api - L3\n\
            - L7 `makima.api.register_tool({spec})` - Register a tool.\n\
            - L11 `makima.api.bare()`\n\n\
            ## Shared helper modules - L15\n\
            - L17 `require(\"makima.color\")` - Terminal colors helper.\n";
        assert_eq!(reference_index(reference), expected);
    }

    /// The website reader is not the agent, so nothing addressed to the agent
    /// may leak out of [`AGENT_NOTES`] into the shared guide.
    #[test]
    fn only_the_skill_speaks_to_the_agent() {
        let skill = skill_content(BUNDLE, "");
        assert!(skill.contains(AGENT_NOTES.trim_end()));
        assert!(
            skill.contains(AGENT_VOICE),
            "the notes must say \"{AGENT_VOICE}\", or the check below proves nothing"
        );
        assert!(
            !guide_page(BUNDLE).contains(AGENT_VOICE),
            "website guide should never say \"{AGENT_VOICE}\""
        );
    }

    #[test]
    fn guide_permission_link_has_an_anchor_in_the_reference() {
        let link = format!("{REFERENCE_URL}#{PERMISSIONS_ANCHOR}");
        assert!(
            guide_page(BUNDLE).contains(&link),
            "guide should link {link}"
        );
        assert!(
            site_page(BUNDLE).contains(&format!("{{#{PERMISSIONS_ANCHOR}}}")),
            "lua api page should carry the {PERMISSIONS_ANCHOR} anchor for {link}"
        );
    }

    #[test]
    fn plugin_dev_index_points_at_reference_headings() {
        let reference = reference(BUNDLE);
        let content = skill_content(BUNDLE, &reference);
        assert!(content.contains(super::REFERENCE_PLACEHOLDER));
        let lines: Vec<&str> = reference.lines().collect();
        let mut checked = 0;
        for line in content.lines() {
            let Some((num, rest)) = line
                .strip_prefix("- L")
                .and_then(|rest| rest.split_once(" `"))
            else {
                continue;
            };
            let (Ok(num), Some((sig, _))) = (num.parse::<usize>(), rest.split_once('`')) else {
                continue;
            };
            let target = lines[num - 1];
            assert!(
                target.starts_with(&format!("### `{sig}`")),
                "index L{num} should point at ### `{sig}`, got: {target}"
            );
            checked += 1;
        }
        assert!(
            checked > 100,
            "index should cover the reference, checked {checked}"
        );
    }
}
