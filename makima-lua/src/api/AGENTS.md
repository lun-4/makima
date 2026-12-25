Mirror Neovim's Lua API namespaces (makima.uv = vim.uv, makima.fs = vim.fs, makima.treesitter = vim.treesitter).
Keep function signatures identical so plugins can be copy-pasted between Neovim and makima.
Only exception is the UI API, neovim's has baggage.

## Design

Our goal is to let plugin authors have as much freedom as possible, that's why desiging the APIs should be looked at as simple primitives you combine together.

## Error convention

Fallible runtime operations return the pair (value, err) and never throw.
Throwing is reserved for programmer errors, like passing a number where a string belongs.
`util/pair.rs` is the single home for that shape: use `Pair<T>`, `err_pair`, `pair`, and `try_pair!` instead of writing a new helper.
A call with nothing to return still answers `(true, nil)` on success, so `if not ok` always means failure.

Tool handlers fail with `{ llm_output = msg, is_error = true }`; a plain string is always success (only `is_error` flags the result as an error to the provider).

## makima.fs backends

All `makima.fs` I/O dispatches through the `FsBackend` trait (`api/fs/mod.rs`), async and object-safe via boxed futures (`BoxFuture<'_, T>`). Backends that perform blocking I/O hop to the smol thread pool themselves (`RealFs` wraps each call in `smol::unblock`); unit tests drive the methods with `smol::block_on`. Two backends:

- `RealFs` (`api/fs/real.rs`): production. The exact semantics `makima.fs` always had — symlinks, gitignore, permissions, real mtimes. Keep it behavior-preserving; the `api::fs::tests` suite in `mod.rs` is the regression proof.
- `InMemoryFs` (`api/fs/in_memory.rs`): hermetic tests. Deliberately dumb — no symlinks, no gitignore, no permissions, file mtime is an insertion counter. Behavior tests must not rely on real-filesystem vagaries (project roots derived from `.git`, gitignore filtering); those belong in the real-backend suite.
- The test-only surface (`InMemoryFs` and the `test_support` module, whose `PluginHostTestExt`/`EventHandleTestExt` traits carry the `*_for_test` helpers) is gated by `#[cfg(debug_assertions)]`, so release builds drop it while dev and test builds share one compiled lib.

The backend is resolved per Lua state via app_data (`FsBackendHandle`); a state that carries none fails every `makima.fs` call, so bare `Lua::new()` unit tests install `RealFs` themselves. Test hosts boot disk-free: `test_support::spawn_host_for_tests` runs on `InMemoryFs` with the synthetic `TEST_STATE_DIR` (never created on the real disk), and `PluginHostGuard::backend()` exposes the backend for assertions (see `tests/plugin_host/in_memory_host.rs`).

## Click contract

Two click channels share one event name and one 1-based `row` convention:

- Float windows deliver `{type = "click", row, col}` from `win:recv()`. `row = 0` means the click landed on chrome or outside the content, an empty row below it included; `col` is the 1-based content column. Rows in the pinned top and bottom bands carry their real content row.
- Transcript tool buffers deliver `{row}` through `buf:on("click")`; `row = 0` is the same chrome/outside sentinel.

`makima.ui.bar` items accept an optional `on_click` callback. It gets the `id` of the clicked span, or nil: once a span has an id, only the spans with one are click targets. An `over_tasks` item keeps its targets while the task switcher is open. `BarStore` (`api/ui/bar.rs`) keeps one registry key per (plugin, item id) next to the item's stable `u32` handle, which the frontend sends back through `EventHandle::click_region`. The key is released when the item is replaced without a callback, cleared, dropped with its agent's chat on `EventHandle::chat_closed` or its session (and the chats of that session's agents) on `EventHandle::session_closed`, unloaded with its plugin, or left behind by an older copy when a reload commits (each item records the load generation of the copy that set it), so click callbacks do not leak. While a copy loads, the live copy's items it replaces or clears wait in `BarStore::displaced`: a failed load drops its own items and puts those back, a commit releases them. A click runs only an item set by the committed copy.

## Callback seams

Autocmd callbacks (and the `Agent:on_*` aliases, which are autocmds filtered to one agent) each run as their own deadline-free task, so they may suspend. Agent events come from the graph (`agent_autocmd::observe`) for every agent, children included, and from frontend envelopes for tool and compaction events; their callbacks get the agent's handle in `ev.agent` and a trusted ctx pinned to it.

## Structured values

Every value that crosses the Lua boundary with fields (options, specs, results, callback arguments) is a serde type. Bindings name that type; they never read or build a `Table` field by field. Helpers live in `api/util/lua_serde.rs`:

- `from_lua::<T>(value)` / `to_lua(lua, &value)`: the only conversions. `to_lua` uses `serialize_options()` (`serialize_none_to_null(false)`), so a `None` field is an absent key, not a null sentinel. Errors name the field path (`prompt: unknown variant ...`).
- `from_lua_serde!(T)` / `into_lua_serde!(T)` give a data-only type `FromLua`/`IntoLua`, so it can be a `lua_fn` parameter or return value (`api/time.rs` `Timestamp`).
- Fields: `Option<T>` for optional keys, `#[serde(default)]` for flags (`api/split.rs` `SplitOpts`). Unknown keys are ignored unless the API already rejected them (`#[serde(deny_unknown_fields)]`). Luau numbers arrive as integers when whole, so `u32` rejects `1.5` and `f64` accepts `2`.
- `OneOrMany<T>` reads `"a"` or `{ "a", "b" }`; an empty table is an empty list.
- `LuaJson` is a free-form JSON document (tool schema, messages, event data). Never pass a `serde_json::Value` to mlua serde: `arbitrary_precision` turns its numbers into tables. As a whole value `LuaJson` uses `json_to_lua`/`lua_to_json_strict`; as a struct field it serializes the same way, but mlua reads a table with a non-zero length as an array and drops its string keys.
- `LuaBytes` is a string-or-buffer value.
- `LuaStringish` is a string or a number written as Lua's `tostring` would (Neovim accepts numbers in argv, env and headers); use it, or `stringish_map`/`optional_stringish_map` with `deserialize_with`, for such string lists and maps.

Model values use the canonical types from `makima-providers` directly, never a flattened copy. A surface that describes a model returns `Model` (`to_lua(lua, &model)`); one that reports the model an agent uses returns `ModelReport`. Input that names a model reads `ModelAddress` or `SelectionArg` from `api/util/selection.rs`: a table carrying `provider` and `id` (a model, a report or a patch passes, other keys ignored except `spec`, which errors with a migration hint) or the `provider/model-id` text a human types, the one place Lua input parses that text. `model_id_from_lua` and `selection_from_lua` wrap them for APIs that report a bad model as a `(nil, err)` pair.

A type that carries Lua functions or userdata has one manual `FromLua` (or `IntoLua`) in the file that defines it. It reads the function fields from the table by hand and decodes the rest with `from_lua_data`, which skips functions and userdata. `api/tool/hint.rs` `PromptHintSpec` is the reference. `from_lua_data` also hides a misspelled callback key from `deny_unknown_fields`, so the `FromLua` calls `reject_unknown_callbacks(table.pairs(), &CALLBACK_KEYS)` (or `unknown_callback_key` to report it its own way) after reading the callbacks it declares. A scalar shorthand (Neovim's `split(s, sep, true)`) is the same: match the scalar, hand the table to `from_lua` (`SplitOpts`).

`src/architecture_tests.rs` `lua_structured_values_are_serde_types` enforces this. It fails on any production use of the `Table` type, `create_table*`, `create_sequence_from`, `as_table`, `raw_get`, `raw_set` or `globals` in makima-lua and makima-lua-macro, outside a `FromLua`/`IntoLua` impl for a type the same file defines, on any `Table as` alias, on the prelude name `LuaTable`, and on any glob import from `mlua`. Sites are keyed by file and scope: the fn, `Type::fn` in an impl, or `scope:method` for a closure registered with `add_*("method", ...)`. `TABLE_SITES` lists the places that are not structured values (module tables, JSON walkers, userdata sequences), each with a reason; never allowlist a whole `add_methods`. Listed entries that no longer match fail the test too. Matching a `Value::Table(_)` variant counts as a use: check with `value.is_table()` and decode instead. A table handed to a plugin callback (an autocmd event, a completion `ctx`, a command's `opts`) is a serde type passed through `to_lua`, so the scan covers callback arguments as well.
