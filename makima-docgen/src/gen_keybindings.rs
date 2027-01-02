use makima_lua::{DEFAULT_KEYS, chord_label};
use makima_ui::keybindings::{
    ALT_SEP, KEYBINDS, KeyLabel, KeybindContext, Platform, all_contexts, default_key_of,
};

const FRONTMATTER: &str = "\
+++
title = \"Keybindings\"
weight = 9
[extra]
group = \"Reference\"
+++";

const LUA_CONTEXT_BINDS: &[(&str, &str, &str)] = &[
    ("Session Picker", "`Ctrl+N`", "New session"),
    ("Session Picker", "`Ctrl+R`", "Rename session"),
    ("Session Picker", "`Ctrl+D`", "Delete session (press twice)"),
    ("Prompt History", "`Ctrl+R`", "Next older match"),
    ("Prompt History", "`Ctrl+D`", "Delete prompt (press twice)"),
];

// Built-in plugins own these globally, so they never reach `KEYBINDS`.
const PLUGIN_BINDS: &[(&str, &str, &str)] = &[
    ("`Ctrl+P`", "`sessions`", "Browse sessions"),
    ("`Ctrl+R`", "`prompt_history`", "Browse prompt history"),
    (
        "`Alt+P`",
        "`previous_prompt`",
        "Previous prompt, however many lines it has",
    ),
    (
        "`Alt+N`",
        "`next_prompt`",
        "Next prompt, or back to your draft",
    ),
    ("`Alt+R`", "`resend`", "Send the last request again"),
    ("`Alt+T`", "`thinking_effort`", "Thinking effort"),
    ("`Ctrl+T`", "`todo_toggle`", "Show or hide the todo panel"),
];

// Mouse has no crossterm KeyEvent to read from, so the contract lives here.
const MOUSE_BINDS: &[(&str, &str)] = &[
    ("Click and drag a scrollbar", "Scroll that surface"),
    (
        "Click a scrollbar track",
        "Jump the scrollbar thumb to that row",
    ),
    (
        "Click a top or bottom bar item",
        "Open its menu, picker, or action",
    ),
    ("Click a picker or menu row", "Select and confirm that row"),
    ("Click outside a modal", "Close it, like `Esc`"),
    (
        "Click and drag over text",
        "Select text, and copy it on release",
    ),
];

/// Follows the Pickers section, the last of [`MAIN_CONTEXTS`].
const PICKER_SIZE: &str = "\nA list is as tall as its entries need, from 40% to 70% of the terminal. While it is open it can grow but never shrinks, so typing a filter does not move it.\n";

const MAIN_CONTEXTS: &[KeybindContext] = &[
    KeybindContext::General,
    KeybindContext::Editing,
    KeybindContext::Streaming,
    KeybindContext::FormInput,
    KeybindContext::Picker,
];

fn label_str(label: KeyLabel) -> String {
    match label {
        KeyLabel::Action(action) => {
            let key =
                default_key_of(action).expect("a row of an action names one with a default key");
            format!("`{key}`")
        }
        KeyLabel::Single(s) => format!("`{s}`"),
        KeyLabel::Alt(a, b) => format!("`{a}`{ALT_SEP}`{b}`"),
        KeyLabel::MacAlt(a, _) => format!("`{a}`"),
        KeyLabel::MacMulti(normal, _) => normal
            .iter()
            .map(|s| format!("`{s}`"))
            .collect::<Vec<_>>()
            .join(ALT_SEP),
    }
}

fn write_table_2col(out: &mut String, rows: &[(String, &str)]) {
    out.push_str("| Key | Action |\n|-----|--------|\n");
    for (key, desc) in rows {
        out.push_str(&format!("| {key} | {desc} |\n"));
    }
}

fn write_section(out: &mut String, ctx: KeybindContext) {
    out.push_str(&format!("\n## {}\n\n", ctx.label()));

    let all_rows: Vec<_> = KEYBINDS.iter().filter(|kb| kb.context == ctx).collect();

    let normal: Vec<_> = all_rows
        .iter()
        .filter(|kb| kb.platform == Platform::All)
        .map(|kb| (label_str(kb.label), kb.description))
        .collect();

    if !normal.is_empty() {
        write_table_2col(out, &normal);
    }

    let mac_only: Vec<_> = all_rows
        .iter()
        .filter(|kb| kb.platform == Platform::MacOnly)
        .map(|kb| (label_str(kb.label), kb.description))
        .collect();

    if !mac_only.is_empty() {
        out.push_str("\n### macOS-specific\n\n");
        write_table_2col(out, &mac_only);
    }
}

fn write_context_specific(out: &mut String) {
    let child_binds: Vec<_> = KEYBINDS
        .iter()
        .filter(|kb| kb.context.parent().is_some())
        .collect();

    if child_binds.is_empty() {
        return;
    }

    out.push_str("\n## Context-Specific\n\n");
    out.push_str("Some pickers add extra bindings on top of the defaults:\n\n");
    out.push_str("| Context | Key | Action |\n|---------|-----|--------|\n");

    for kb in &child_binds {
        let key = label_str(kb.label);
        out.push_str(&format!(
            "| {} | {key} | {} |\n",
            kb.context.label(),
            kb.description
        ));
    }

    for (ctx, key, desc) in LUA_CONTEXT_BINDS {
        out.push_str(&format!("| {ctx} | {key} | {desc} |\n"));
    }
}

fn write_mouse_binds(out: &mut String) {
    out.push_str("\n## Mouse\n\n");
    out.push_str("Every scrollable surface has a draggable scrollbar. Chips, menu rows, pickers, dialogs, and plugin surfaces are clickable.\n\n");
    out.push_str("| Action | Result |\n|--------|--------|\n");
    for (action, result) in MOUSE_BINDS {
        out.push_str(&format!("| {action} | {result} |\n"));
    }
    out.push_str("\nMessages are copied as Markdown. The selection decides how much markup comes along: a word inside a heading is just that word, a heading with the paragraph below it keeps its `#`. Start on a bullet, number, or quote bar to take the marker too. To copy text the way it is drawn, turn off [`ui.copy_markdown`](/docs/configuration/#ui).\n");
}

fn write_plugin_binds(out: &mut String) {
    out.push_str("\n## Plugins\n\n");
    out.push_str("Built-in plugins register these themselves, and your own plugins can add more with `makima.keymap.set`. Move one by its name, as `makima.keymap.set(\"n\", \"<M-j>\", \"todo_toggle\")` does:\n\n");
    out.push_str("| Key | Name | Action |\n|-----|------|--------|\n");
    for (key, name, desc) in PLUGIN_BINDS {
        out.push_str(&format!("| {key} | {name} | {desc} |\n"));
    }
}

fn write_inheritance(out: &mut String) {
    let children: Vec<_> = all_contexts()
        .filter(|ctx| ctx.parent().is_some())
        .collect();

    if children.is_empty() {
        return;
    }

    out.push_str("\n## Context Inheritance\n\n");
    out.push_str("Child contexts inherit their parent's bindings and add their own.\n\n");

    let mut by_parent: Vec<(KeybindContext, Vec<&str>)> = Vec::new();
    for child in &children {
        let parent = child.parent().unwrap();
        if let Some(entry) = by_parent.iter_mut().find(|(p, _)| *p == parent) {
            entry.1.push(child.label());
        } else {
            by_parent.push((parent, vec![child.label()]));
        }
    }

    for (parent, kids) in &by_parent {
        let list = kids.join(", ");
        out.push_str(&format!(
            "- **{}** is the base for: {list}\n",
            parent.label()
        ));
    }
}

pub fn generate() -> String {
    let mut out = String::from(FRONTMATTER);
    out.push_str("\n\n# Keybindings\n\n");
    out.push_str("On macOS, some bindings use Option or Fn keys instead (run `/help` for exact keybindings).\n");

    for &ctx in MAIN_CONTEXTS {
        write_section(&mut out, ctx);
    }
    out.push_str(PICKER_SIZE);

    write_context_specific(&mut out);
    write_mouse_binds(&mut out);
    write_plugin_binds(&mut out);
    write_inheritance(&mut out);
    write_overrides(&mut out);

    out
}

fn write_overrides(out: &mut String) {
    out.push_str("\n## Overriding Keybindings\n\n");
    out.push_str(
        "The keys of the chat screen are named actions, and their defaults live \
         in the same keymap that `makima.keymap.set` writes to. A mapping on the \
         key of a default replaces it. A mapping to the name of an action moves \
         the action there, and its old key does nothing anymore:\n\n",
    );
    out.push_str(
        "```lua\n\
         -- Copy the prompt with Alt+C. Ctrl+Y then does nothing.\n\
         makima.keymap.set(\"n\", \"<M-c>\", \"copy_prompt\")\n\
         -- Switch the mode with Ctrl+G instead of Shift+Tab.\n\
         makima.keymap.set(\"n\", \"<C-g>\", \"toggle_mode\")\n\
         -- Ctrl+Shift+Y does nothing at all.\n\
         makima.keymap.del(\"n\", \"<C-S-y>\")\n\
         ```\n\n",
    );
    out.push_str(
        "`makima.keymap.del` on a key that a plugin bound gives the default \
         back. On a key that no plugin bound, it takes the default away. The \
         help window, the hints and `makima.keymap.chord` show the keys as they \
         are bound now, and a hint whose action has no key is left out.\n\n",
    );
    out.push_str(
        "What `init.lua` binds, moves or deletes stays so, although the \
         bundled plugins load after it and bind keys of their own. So one \
         `del` in `init.lua` frees a key of both the default and the bundled \
         plugin. To take `Ctrl+T` from the todo panel and keep the plan on \
         it, bind the action instead: \
         `makima.keymap.set(\"n\", \"<C-t>\", \"plan_toggle\")`. A name \
         that no plugin defined once all plugins loaded is most likely \
         mistyped, and Makima warns of it.\n\n",
    );
    out.push_str("Precedence, high to low:\n\n");
    out.push_str(
        "1. **Suspend** (`Ctrl+Z`, Unix). Always wins, non-remappable.\n\
         2. **Modal and overlay keys.** An open modal or picker consumes \
         its keys first, so they cannot be shadowed while open. While a plan \
         waits for review, `plan_toggle` takes its key before plugin keymaps.\n\
         3. **The keymap**: plugin mappings over the built-in defaults.\n\
         4. **`Ctrl+C`** copies a selection, clears the prompt, stops or \
         quits. It is not a named action, so it cannot move, but a mapping \
         on it shadows it.\n\n",
    );
    out.push_str(
        "Only single-key bindings can be overridden. Multi-key combinations \
         and non-key rows (like `Type` to filter) cannot. The keys inside \
         pickers, lists, forms and the windows of plugins stay as they are, \
         and so do the keys that their footers name. A thread in \
         `makima ukai` and the web page keep the default keys of the \
         actions.\n\n",
    );
    write_actions(out);
    out.push_str("### Recovering from a bad keymap\n\n");
    out.push_str(
        "If an override leaves Makima stuck (a rebound `Ctrl+C`, a modal \
         that won't close, a plugin that throws on load), boot without \
         user `init.lua`:\n\n",
    );
    out.push_str("```bash\nmakima --no-plugins\n```\n\n");
    out.push_str(
        "Skips user `init.lua` files (global and project) but keeps the \
         Lua host and builtin plugins running, so tools still work. \
         `permissions.toml`, custom commands, and env files load as \
         usual.\n\n",
    );
    out.push_str(
        "The default keymap lives in Rust, not in a plugin, so `--no-plugins` \
         never drops it.\n\n",
    );
    out.push_str("## Shell and images\n\n");
    out.push_str(
        "- Prefix a line with `!` to run a shell command yourself (5 minute \
         timeout). The selected agent receives the result with its next user turn, \
         even after reopening the session. Use `!!` to hide the command and its output from the agent. \
         This is an input convention, not a key.\n\
         - `Ctrl+V` (the action `paste_image`) pastes an image from the clipboard \
         into the prompt when the model supports vision. You can also paste \
         image file paths.\n",
    );
}

fn write_actions(out: &mut String) {
    out.push_str("### Actions\n\n");
    out.push_str(
        "The names that `makima.keymap.set`, `makima.keymap.chord` and \
         `makima.ui.action` take, with their default keys. The actions that \
         have no default key are listed on `makima.ui.action`.\n\n",
    );
    out.push_str("| Action | Default key |\n|--------|-------------|\n");
    for default in DEFAULT_KEYS {
        let name: &str = default.action.into();
        let key = chord_label((default.code, default.modifiers));
        out.push_str(&format!("| `{name}` | `{key}` |\n"));
    }
    out.push('\n');
}
