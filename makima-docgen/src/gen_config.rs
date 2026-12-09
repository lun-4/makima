use std::fmt::Write;
use std::sync::Arc;

use makima_agent::tools::ToolRegistry;
use makima_config::{
    AgentConfig, BellConfig, ConfigField, DEFAULT_AUTOCOMPLETE_HEIGHT, DEFAULT_MAX_LOG_FILES,
    DEFAULT_MAX_OUTPUT_LINES, DEFAULT_MOUSE_SCROLL_LINES, MIN_TOOL_OUTPUT_LINES, NetConfig,
    ProviderConfig, StorageConfig, TOP_LEVEL_FIELDS, ToolOutputLines, UiConfig,
};
use makima_lua::{PluginHost, PluginOptionSpecs};

use crate::gen_folder_trust::POLICY_EXAMPLE;
use crate::gen_providers::{builtin_registry, example_specs};

const EXAMPLE_SPECS: usize = 2;

fn write_table_with_min(out: &mut String, fields: &[ConfigField]) {
    writeln!(out, "| Field | Type | Default | Min | Description |").unwrap();
    writeln!(out, "|-------|------|---------|-----|-------------|").unwrap();
    for f in fields {
        let default = f.default.format_default();
        let min = f.min.map_or("-".to_string(), |v| v.to_string());
        writeln!(
            out,
            "| `{name}` | {ty} | `{default}` | {min} | {desc} |",
            name = f.name,
            ty = escape_pipes(f.ty),
            desc = f.description,
        )
        .unwrap();
    }
}

fn write_table_no_min(out: &mut String, fields: &[ConfigField]) {
    writeln!(out, "| Field | Type | Default | Description |").unwrap();
    writeln!(out, "|-------|------|---------|-------------|").unwrap();
    for f in fields {
        let default = f.default.format_default();
        writeln!(
            out,
            "| `{name}` | {ty} | `{default}` | {desc} |",
            name = f.name,
            ty = escape_pipes(f.ty),
            desc = f.description,
        )
        .unwrap();
    }
}

fn escape_pipes(ty: &str) -> String {
    ty.replace('|', "\\|")
}

fn has_any_min(fields: &[ConfigField]) -> bool {
    fields.iter().any(|f| f.min.is_some())
}

fn lua_section_name(heading: &str) -> String {
    heading
        .trim_start_matches('[')
        .trim_end_matches(']')
        .to_string()
}

fn write_section(out: &mut String, heading: &str, fields: &[ConfigField]) {
    let lua_name = lua_section_name(heading);
    writeln!(out, "### `{lua_name}`\n").unwrap();
    if has_any_min(fields) {
        write_table_with_min(out, fields);
    } else {
        write_table_no_min(out, fields);
    }
    writeln!(out).unwrap();
}

fn write_plugin_options(out: &mut String, specs: &PluginOptionSpecs) {
    for (plugin, options) in specs {
        writeln!(out, "### `plugins.{plugin}`\n").unwrap();
        writeln!(out, "| Field | Type | Default | Min | Description |").unwrap();
        writeln!(out, "|-------|------|---------|-----|-------------|").unwrap();
        for o in options {
            let default = o
                .default
                .as_ref()
                .map_or("-".to_string(), |d| format!("`{d}`"));
            let min = o.min.map_or("-".to_string(), |m| m.to_string());
            writeln!(
                out,
                "| `{name}` | {ty} | {default} | {min} | {desc} |",
                name = o.name,
                ty = o.ty,
                desc = o.desc,
            )
            .unwrap();
        }
        writeln!(out).unwrap();
    }
}

fn collect_plugin_options() -> PluginOptionSpecs {
    let host =
        PluginHost::with_all_builtins(Arc::new(ToolRegistry::new())).expect("loading builtins");
    let specs = host.plugin_options().expect("collecting plugin options");
    assert!(
        !specs.is_empty(),
        "no plugin declared options; the plugins reference would be empty"
    );
    specs
}

fn write_theme_section(out: &mut String) {
    writeln!(out, "### `ui.theme`\n").unwrap();
    writeln!(
        out,
        "Name of the color theme to load at startup, overriding the theme you \
         last picked interactively. If unset, Makima keeps your last selection \
         (the built-in default on first run). An unknown name is ignored with \
         a warning.\n"
    )
    .unwrap();
    let names = makima_ui::BUNDLED_THEMES
        .iter()
        .map(|t| format!("`{}`", t.name))
        .collect::<Vec<_>>()
        .join(", ");
    writeln!(out, "Available themes: {names}.\n").unwrap();
    writeln!(
        out,
        "You can add your own themes too. Drop a `<name>.toml` file into \
         `themes/` inside your Makima config directory, for example \
         `~/.config/makima/themes/`. If it reuses a built-in name, yours wins.\n"
    )
    .unwrap();
    writeln!(
        out,
        "Themes use 24-bit colors, but not every terminal can show them. Makima \
         checks the environment, terminfo, and the terminal itself, and when \
         truecolor is missing it quietly falls back to the closest of the 256 \
         classic terminal colors. If detection gets it wrong, set \
         `MAKIMA_TRUECOLOR=1` to force truecolor or `MAKIMA_TRUECOLOR=0` to force \
         the fallback.\n"
    )
    .unwrap();
    writeln!(
        out,
        "A theme TOML file can define optional `italic` and `bold_italic` keys \
         inside its `[ui]` table. These are theme styles, not fields in the \
         `ui` table passed to `makima.setup()`. Without `[ui].italic`, Markdown \
         italics use the foreground from the `markup.italic` syntax scope. An \
         explicit `[ui].italic` takes precedence. Makima adds the italic \
         modifier in either case.\n\nWithout `[ui].bold_italic`, bold italics preserve \
         the resolved bold style, including its colors and modifiers, and add \
         italic. An explicit `[ui].bold_italic` takes precedence and receives \
         both bold and italic modifiers, even when it only specifies a color.\n\n\
         ```toml\n[ui]\nitalic = {{ fg = \"yellow\" }}\nbold_italic = {{ fg = \"orange\" }}\n```\n"
    )
    .unwrap();
    writeln!(
        out,
        "The input caret uses `cursor` when the terminal has focus and \
         `cursor_unfocused` when focus is lost. `cursor_unfocused` defaults \
         to `cursor`, so themes only need it when the two should differ. \
         Terminals that do not report focus events keep the focused caret. \
         A theme without a `cursor` entry keeps a reversed caret.\n"
    )
    .unwrap();
    writeln!(
        out,
        "Theme files can also carry an optional `[completion]` table that \
         recolors the `@` reference popup per candidate kind. Each key takes \
         the same style definition as other UI styles: `fg` and `bg` (a \
         palette color name or a `#rrggbb` value) plus a `modifiers` array \
         (`\"bold\"`, `\"italic\"`, `\"underlined\"`).\n"
    )
    .unwrap();
    writeln!(
        out,
        "| Key | Meaning | Falls back to |\n|---|---|---|\n\
         | `file` | File and directory candidates | `accent` |\n\
         | `skill` | Skill references | `accent` |\n\
         | `subagent` | Subagent references | `accent` |\n\
         | `model` | Model references | `accent` |\n"
    )
    .unwrap();
    writeln!(
        out,
        "Kinds registered by your own completion sources (via \
        `makima.api.register_completion_source`) fall back to the plain item \
        style until your theme defines them.\n"
    )
    .unwrap();
}

fn write_tool_output_section(out: &mut String) {
    writeln!(out, "### `ui.tool_output_lines`\n").unwrap();
    writeln!(
        out,
        "How many lines of output to show per tool in the UI. \
         All values are `usize` with a minimum of {MIN_TOOL_OUTPUT_LINES}.\n"
    )
    .unwrap();
    writeln!(out, "| Field | Default |").unwrap();
    writeln!(out, "|-------|---------|").unwrap();
    for (name, default) in ToolOutputLines::FIELD_DEFAULTS {
        writeln!(out, "| `{name}` | {default} |",).unwrap();
    }
    writeln!(out).unwrap();
}

fn write_bell_section(out: &mut String) {
    writeln!(out, "### `ui.bell`\n").unwrap();
    writeln!(
        out,
        "Ring the terminal bell (`\\x07`) on these events. All values are \
         `bool`, defaulting to `true`. Disable any of them to silence just \
         that event.\n"
    )
    .unwrap();
    writeln!(out, "| Field | Default |").unwrap();
    writeln!(out, "|-------|---------|").unwrap();
    for (name, default) in BellConfig::FIELD_DEFAULTS {
        writeln!(out, "| `{name}` | {default} |",).unwrap();
    }
    writeln!(out).unwrap();
}

fn write_net_section(out: &mut String) {
    write_section(out, "[net]", NetConfig::FIELDS);
    writeln!(
        out,
        "`makima.net.request` refuses private, loopback and metadata addresses, \
         because the model picks the URLs. List a host here to let it through. \
         Providers use `makima.net.send`, which has no such guard, so a local \
         model server needs no entry:\n"
    )
    .unwrap();
    writeln!(
        out,
        "\
```lua
makima.setup({{
    net = {{
        allowed_private_hosts = {{ \"localhost:8080\", \"nas.lan\", \"10.0.0.0/8\" }},
    }},
}})
```\n"
    )
    .unwrap();
    writeln!(
        out,
        "An entry with no port covers every port. A name you list is allowed \
         whatever it resolves to. A name you did not list stays blocked when \
         DNS lands it on a private address, unless that address falls in a \
         range you allowed, so keep ranges as small as the service needs. \
         Every redirect hop is checked against the same list. \
         [Permissions](/docs/permissions/#network-addresses) covers what the \
         guard protects.\n"
    )
    .unwrap();
}

/// `paths` is a `Vec<String>`, which the `ConfigValue` table cannot describe,
/// so this section is prose like `net.allowed_private_hosts`.
fn write_trust_section(out: &mut String) {
    writeln!(out, "### `trust`\n").unwrap();
    writeln!(
        out,
        "Answers the folder trust question in advance. Read from the global \
         `~/.config/makima/init.lua` only, since a project file that could set \
         it would be trusting itself:\n"
    )
    .unwrap();
    writeln!(out, "{POLICY_EXAMPLE}\n").unwrap();
    writeln!(
        out,
        "`paths` is a list of globs matched against the project root, empty by \
         default. `prompt` is a bool, `true` by default. Setting it to `false` \
         drops the startup card and leaves the folder restricted unless a \
         `paths` entry matches. \
         [Folder Trust](/docs/folder-trust/#trust-policy) covers glob syntax \
         and which run modes apply the policy.\n"
    )
    .unwrap();
}

pub fn generate() -> String {
    let mut out = String::with_capacity(4096);
    let examples = example_specs(&builtin_registry(), EXAMPLE_SPECS);

    writeln!(
        out,
        "\
+++
title = \"Configuration\"
weight = 2
[extra]
group = \"Getting Started\"
+++

# Configuration

Settings go in `init.lua`, a Lua script that calls `makima.setup()`. Same language as plugins.

Two places, both optional:

- **Global**: `~/.config/makima/init.lua`
- **Project**: `.makima/init.lua` (relative to your working directory)

When both exist, project settings override global ones. Neither file is required.

## Example

```lua
makima.setup({{
    ui = {{
        splash_animation = true,
        mouse_scroll_lines = {mouse_scroll},
        autocomplete_height = {autocomplete_height},
        theme = \"tokyonight\",
        tool_output_lines = {{
            bash = {tol_bash},
            read = {tol_read},
        }},
    }},
    agent = {{
        max_output_lines = {max_output_lines},
    }},
    provider = {{
        default_model = \"{default_model}\",
        allowed_models = {{ \"{allowed_provider}/*\", \"{allowed_model}\" }},
        excluded_models = {{ \"*/*-preview\" }},
    }},

    storage = {{
        max_log_files = {max_log_files},
    }},
    plugins = {{
        bash = {{ timeout_secs = 180 }},
        index = {{ max_file_size_mb = 4 }},
    }},
}})
```

All fields are optional. Typos in field names cause an error right away.

`provider.allowed_models` is a list of glob patterns for qualified `provider/model-id` specs. `*` also matches `/`, so `provider/*` includes nested model IDs. When the list is empty or omitted, every model is allowed. `provider.excluded_models` removes matching models after that, so exclusions always win. A project list replaces the matching global list; omit it to inherit or use `{{}}` to clear it. The policy applies to selectors, CLI and API model changes, delegation, and `makima models`.

`makima.setup()` can only be called once per init.lua.

## Full Reference
",
        mouse_scroll = DEFAULT_MOUSE_SCROLL_LINES + 2,
        autocomplete_height = DEFAULT_AUTOCOMPLETE_HEIGHT,
        tol_bash = ToolOutputLines::DEFAULT.bash + 3,
        tol_read = ToolOutputLines::DEFAULT.read + 2,
        max_output_lines = DEFAULT_MAX_OUTPUT_LINES + 1000,
        max_log_files = DEFAULT_MAX_LOG_FILES / 2,
        default_model = examples[0],
        allowed_provider = examples[0].split_once('/').expect("a provider/model spec").0,
        allowed_model = examples[1],
    )
    .unwrap();

    writeln!(out, "### Top-level\n").unwrap();
    write_table_no_min(&mut out, TOP_LEVEL_FIELDS);
    writeln!(out).unwrap();

    write_section(&mut out, "[ui]", UiConfig::FIELDS);
    write_theme_section(&mut out);
    write_tool_output_section(&mut out);
    write_bell_section(&mut out);
    write_section(&mut out, "[agent]", AgentConfig::FIELDS);
    write_section(&mut out, "[provider]", ProviderConfig::FIELDS);
    write_section(&mut out, "[storage]", StorageConfig::FIELDS);
    write_net_section(&mut out);
    write_trust_section(&mut out);

    writeln!(out, "## Plugins\n").unwrap();
    writeln!(
        out,
        "The `plugins` table turns plugins on or off and passes options to \
         them. All bundled plugins are on by default. Set \
         `enabled = false` to turn one off.\n\n\
         A plugin that is off never loads, so its tool name is free for one \
         of your own plugins to take. Permission rules are keyed by the tool \
         name alone, and names such as `bash`, `write`, and `task_spawn` already \
         have rules in makima. A plugin that takes one of them inherits those \
         rules, together with any \"always allow\" you saved. Makima warns you \
         at load when this happens.\n\n\
         Each plugin checks its own options at startup. A typo, a wrong \
         type, or an unknown plugin name gives you a clear error right \
         away.\n\n\
         The edit plugin's extra tools are options too: \
         `plugins.edit = {{ multiedit = false, edit_lines = true }}`. \
         The old `tools` table is gone. If your config still uses it, \
         Makima stops at startup and shows you the new form.\n\n\
         This table is for bundled plugins only. Your own plugins go in \
         `~/.config/makima/lua/`, see [Plugins](/docs/plugins/).\n"
    )
    .unwrap();
    writeln!(
        out,
        "\
```lua
makima.setup({{
    plugins = {{
        bash = {{ timeout_secs = 180 }},
        websearch = {{ enabled = false }},
    }},
}})
```\n"
    )
    .unwrap();

    write_plugin_options(&mut out, &collect_plugin_options());

    writeln!(out, "## Validation\n").unwrap();
    writeln!(
        out,
        "If a value is below its minimum, Makima shows a `ConfigError` with the field name, \
         value, and minimum."
    )
    .unwrap();

    writeln!(
        out,
        "
## Directory layout

Makima follows platform directory conventions. On Linux and macOS that is XDG. On Windows, config, data, state, and logs all live under Roaming AppData (Windows has no separate state dir in this layout).

| Purpose | Linux / macOS | Windows |
|---------|---------------|---------|
| Config | `~/.config/makima/` | `%APPDATA%\\makima\\` |
| Data | `~/.local/share/makima/` | `%APPDATA%\\makima\\` |
| State | `~/.local/state/makima/` | `%APPDATA%\\makima\\` |
| Logs | `~/.local/logs/makima/` | `%APPDATA%\\makima\\` |
| Cache | `~/.cache/makima/` | `%LOCALAPPDATA%\\makima\\` |

Config holds `init.lua`, `permissions.toml`, `mcp.toml`, `providers.toml`, and `commands/`. State holds sessions, provider credentials (`auth/<provider>.json`, readable only by you), memories, plans, and model-tier overrides. Cache holds the provider catalog (`models-dev/`). The install script puts the binary under `%LOCALAPPDATA%\\makima` on Windows; that is separate from these runtime dirs.

## Personal Instructions

On top of the project instruction files Makima loads from the git root down to the cwd (`AGENTS.md`, `CLAUDE.md`, and friends; see [Context](/docs/context/#instruction-files)), you can add:

- `AGENTS.local.md` in any of those project directories for per-directory preferences (gitignored)
- `~/.config/makima/AGENTS.md` for preferences that apply to all projects

All of these are added to the system prompt at the start of every session.

## Memory

The `memory` tool and `/memory` command store small Markdown notes under the state directory, scoped per project:

`…/state/makima/projects/<project-id>/memories/`

(Linux/macOS: `~/.local/state/makima/…`; Windows: `%APPDATA%\\makima\\…`). Use them for non-obvious gotchas and decisions that should survive across sessions. They are separate from skills and from `AGENTS.md`.

Related pages: [Skills](/docs/skills/), [CLI](/docs/cli/), [Providers](/docs/providers/#providers-toml)."
    )
    .unwrap();

    out
}

#[cfg(test)]
mod tests {
    use makima_config::DEFAULT_AUTOCOMPLETE_HEIGHT;

    use super::generate;

    #[test]
    fn autocomplete_height_metadata_and_docs() {
        let page = generate();
        assert!(page.contains(&format!(
            "autocomplete_height = {DEFAULT_AUTOCOMPLETE_HEIGHT},"
        )));
        assert!(page.contains(&format!(
            "| `autocomplete_height` | number | `{DEFAULT_AUTOCOMPLETE_HEIGHT}` | - | Fraction of terminal height used for slash command-argument suggestions; must be finite and in (0, 1] |"
        )));
    }

    #[test]
    fn generated_docs_describe_italic_theme_fallback() {
        let docs = generate();

        assert!(docs.contains("Makima adds the italic modifier in either case"));
    }
}
