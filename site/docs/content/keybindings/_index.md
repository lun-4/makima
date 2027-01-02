+++
title = "Keybindings"
weight = 9
[extra]
group = "Reference"
+++

# Keybindings

On macOS, some bindings use Option or Fn keys instead (run `/help` for exact keybindings).

## General

| Key | Action |
|-----|--------|
| `Ctrl+C` | Quit / clear input / copy selection |
| `Ctrl+H` | Show keybindings |
| `Ctrl+F` | Search messages |
| `Ctrl+S` | File picker |
| `Ctrl+O` | Open plan in editor |
| `Ctrl+T` | Toggle plan panel |
| `Ctrl+X` | Open tasks |
| `Ctrl+M` | Model picker |
| `Alt+S` | Show all thinking |
| `Alt+H` | Collapse all thinking |
| `Alt+M` | Defer an input prompt, press again to restore |

## Editing

| Key | Action |
|-----|--------|
| `Enter` | Submit prompt |
| `Shift+Enter` / `Ctrl+Enter` / `Ctrl+J` / `Alt+Enter` | Newline |
| `Shift+Tab` | Toggle mode |
| `/command` | Open command palette |
| `Ctrl+W` | Delete word backward |
| `Alt+←` / `Alt+→` | Move word left / right |
| `Shift+motion` | Select text |
| `Ctrl+K` | Delete to end of line |
| `Ctrl+A` | Jump to start of line |
| `Home` / `End` | Jump to start/end of line |
| `Ctrl+U` | Scroll half page up |
| `Ctrl+D` | Scroll half page down |
| `Ctrl+Y` | Copy the whole prompt |
| `Ctrl+Shift+Y` | Cut the whole prompt |
| `Ctrl+V` | Paste an image, or the image whose path is on the clipboard |
| `Alt+←` / `Alt+→` | Go over the attached images, at the end of the text |
| `Del` | Remove the image that is picked |
| `Ctrl+E` | Jump to end of line |
| `Ctrl+G` | Scroll to top |
| `Ctrl+Alt+G` | Scroll to bottom |
| `Ctrl+Q` | Pop queue |
| `Alt+O` | Edit input in external editor |
| `Alt+Z` | Undo the last edit, clear or recall |

### macOS-specific

| Key | Action |
|-----|--------|
| `⌥⌫` | Delete word backward |
| `Ctrl+Del` / `⌥Del` | Delete word forward |

## While Streaming

| Key | Action |
|-----|--------|
| `Ctrl+B` | Move the running tool call to the background |
| `↑` / `↓` | Navigate input history |
| `Esc Esc` | Cancel active work on the viewed agent or open its rewind picker if it is idle |

## Form

| Key | Action |
|-----|--------|
| `↑` / `↓` | Navigate options |
| `Enter` | Select option |
| `Space` | Toggle parallel implementation |
| `Ctrl+O` | Edit plan |
| `Ctrl+M` | Choose implementation model |
| `Esc` | Close |

## Pickers

| Key | Action |
|-----|--------|
| `↑` / `↓` | Navigate |
| `Enter` | Select |
| `Esc` | Close |
| `Type` | Filter |
| `PageUp` / `PageDown` | Scroll page up / down |
| `Ctrl+U` / `Ctrl+D` | Scroll page up / down |

A list is as tall as its entries need, from 40% to 70% of the terminal. While it is open it can grow but never shrinks, so typing a filter does not move it.

## Context-Specific

Some pickers add extra bindings on top of the defaults:

| Context | Key | Action |
|---------|-----|--------|
| Queue | `Enter` | Delete item |
| Queue | `e` | Take item back into the input to edit it |
| Commands | `Tab` | Complete command |
| Model Picker | `Tab/Shift+Tab` | Move between the model list and its options |
| Model Picker | `↑/↓ or Space/←/→` | Cycle the focused option through its values |
| Model Picker | `!/@/#/$` | Set tier (strong/medium/weak/compaction) from the model list |
| Session Picker | `Ctrl+N` | New session |
| Session Picker | `Ctrl+R` | Rename session |
| Session Picker | `Ctrl+D` | Delete session (press twice) |
| Prompt History | `Ctrl+R` | Next older match |
| Prompt History | `Ctrl+D` | Delete prompt (press twice) |

## Mouse

Every scrollable surface has a draggable scrollbar. Chips, menu rows, pickers, dialogs, and plugin surfaces are clickable.

| Action | Result |
|--------|--------|
| Click and drag a scrollbar | Scroll that surface |
| Click a scrollbar track | Jump the scrollbar thumb to that row |
| Click a top or bottom bar item | Open its menu, picker, or action |
| Click a picker or menu row | Select and confirm that row |
| Click outside a modal | Close it, like `Esc` |
| Click and drag over text | Select text, and copy it on release |

Messages are copied as Markdown. The selection decides how much markup comes along: a word inside a heading is just that word, a heading with the paragraph below it keeps its `#`. Start on a bullet, number, or quote bar to take the marker too. To copy text the way it is drawn, turn off [`ui.copy_markdown`](/docs/configuration/#ui).

## Plugins

Built-in plugins register these themselves, and your own plugins can add more with `makima.keymap.set`. Move one by its name, as `makima.keymap.set("n", "<M-j>", "todo_toggle")` does:

| Key | Name | Action |
|-----|------|--------|
| `Ctrl+P` | `sessions` | Browse sessions |
| `Ctrl+R` | `prompt_history` | Browse prompt history |
| `Alt+P` | `previous_prompt` | Previous prompt, however many lines it has |
| `Alt+N` | `next_prompt` | Next prompt, or back to your draft |
| `Alt+R` | `resend` | Send the last request again |
| `Alt+T` | `thinking_effort` | Thinking effort |
| `Ctrl+T` | `todo_toggle` | Show or hide the todo panel |

## Context Inheritance

Child contexts inherit their parent's bindings and add their own.

- **Pickers** is the base for: Task Picker, Theme Picker, Model Picker, Queue, Commands, Search, File Picker

## Overriding Keybindings

The keys of the chat screen are named actions, and their defaults live in the same keymap that `makima.keymap.set` writes to. A mapping on the key of a default replaces it. A mapping to the name of an action moves the action there, and its old key does nothing anymore:

```lua
-- Copy the prompt with Alt+C. Ctrl+Y then does nothing.
makima.keymap.set("n", "<M-c>", "copy_prompt")
-- Switch the mode with Ctrl+G instead of Shift+Tab.
makima.keymap.set("n", "<C-g>", "toggle_mode")
-- Ctrl+Shift+Y does nothing at all.
makima.keymap.del("n", "<C-S-y>")
```

`makima.keymap.del` on a key that a plugin bound gives the default back. On a key that no plugin bound, it takes the default away. The help window, the hints and `makima.keymap.chord` show the keys as they are bound now, and a hint whose action has no key is left out.

What `init.lua` binds, moves or deletes stays so, although the bundled plugins load after it and bind keys of their own. So one `del` in `init.lua` frees a key of both the default and the bundled plugin. To take `Ctrl+T` from the todo panel and keep the plan on it, bind the action instead: `makima.keymap.set("n", "<C-t>", "plan_toggle")`. A name that no plugin defined once all plugins loaded is most likely mistyped, and Makima warns of it.

Precedence, high to low:

1. **Suspend** (`Ctrl+Z`, Unix). Always wins, non-remappable.
2. **Modal and overlay keys.** An open modal or picker consumes its keys first, so they cannot be shadowed while open. While a plan waits for review, `plan_toggle` takes its key before plugin keymaps.
3. **The keymap**: plugin mappings over the built-in defaults.
4. **`Ctrl+C`** copies a selection, clears the prompt, stops or quits. It is not a named action, so it cannot move, but a mapping on it shadows it.

Only single-key bindings can be overridden. Multi-key combinations and non-key rows (like `Type` to filter) cannot. The keys inside pickers, lists, forms and the windows of plugins stay as they are, and so do the keys that their footers name. A thread in `makima ukai` and the web page keep the default keys of the actions.

### Actions

The names that `makima.keymap.set`, `makima.keymap.chord` and `makima.ui.action` take, with their default keys. The actions that have no default key are listed on `makima.ui.action`.

| Action | Default key |
|--------|-------------|
| `help` | `Ctrl+H` |
| `search` | `Ctrl+F` |
| `file_picker` | `Ctrl+S` |
| `plan_editor` | `Ctrl+O` |
| `plan_toggle` | `Ctrl+T` |
| `tasks` | `Ctrl+X` |
| `model_picker` | `Ctrl+M` |
| `show_all_thinking` | `Alt+S` |
| `collapse_all_thinking` | `Alt+H` |
| `toggle_mode` | `Shift+Tab` |
| `delete_word` | `Ctrl+W` |
| `kill_line` | `Ctrl+K` |
| `line_start` | `Ctrl+A` |
| `line_end` | `Ctrl+E` |
| `scroll_half_up` | `Ctrl+U` |
| `scroll_half_down` | `Ctrl+D` |
| `scroll_top` | `Ctrl+G` |
| `resume_auto_scroll` | `Ctrl+Alt+G` |
| `move_to_background` | `Ctrl+B` |
| `pop_queue` | `Ctrl+Q` |
| `edit_input` | `Alt+O` |
| `undo` | `Alt+Z` |
| `defer_input` | `Alt+M` |
| `paste_image` | `Ctrl+V` |
| `copy_prompt` | `Ctrl+Y` |
| `cut_prompt` | `Ctrl+Shift+Y` |

### Recovering from a bad keymap

If an override leaves Makima stuck (a rebound `Ctrl+C`, a modal that won't close, a plugin that throws on load), boot without user `init.lua`:

```bash
makima --no-plugins
```

Skips user `init.lua` files (global and project) but keeps the Lua host and builtin plugins running, so tools still work. `permissions.toml`, custom commands, and env files load as usual.

The default keymap lives in Rust, not in a plugin, so `--no-plugins` never drops it.

## Shell and images

- Prefix a line with `!` to run a shell command yourself (5 minute timeout). The selected agent receives the result with its next user turn, even after reopening the session. Use `!!` to hide the command and its output from the agent. This is an input convention, not a key.
- `Ctrl+V` (the action `paste_image`) pastes an image from the clipboard into the prompt when the model supports vision. You can also paste image file paths.
