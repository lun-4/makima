# 410 + 419: Status bars and toasts as Lua plugins

## Goal

Move the TUI's top bar, its bottom status bar, and its flash messages out of Rust. Two host-rendered, frontend-neutral widgets (bars and toasts) carry them, fed by two bundled Lua plugins (`bars` and `toasts`). Then rearrange the bars: the running model on the bottom left, agent state on the bottom right, and session-wide state in the top bar.

## Implementation Summary

**Scope.** This covers #410 (the status bar in a guest plugin) and refines #419. It is the first gradual step toward #159 (a frontend-neutral widget protocol). It follows `VISION.md`: UI is guest-layer policy, and moving policy into Luau must shrink the kernel.

**One PR.** Everything lands in PR #442 (`philpax.419-status-bar-order`), on top of its commit `1af44b6b2`.
- That commit already reorders the Rust bar (mode, spinner, …, figures, plugin content, model, settings, permission) and makes the usage acknowledgement generic. It closes #419 and #437.
- "Today's bar" below means the bar at that commit.
- The PR then also closes #410. Its title and description are rewritten to cover the whole change.

**Agreed decisions (operator):**

- **Semantic widgets, not Lua-painted windows.**
  - Plugins describe bar items and toasts as data. The frontend lays them out, truncates, animates, hit-tests and handles hover. Lua never measures cells for these surfaces.
  - Floats (`makima.ui.open_win`) are not used. They cannot reserve rows, are only clickable when focused (which makes them modal), receive no hover, and pin an 80 ms repaint.
- **Everything moves, including `[yolo]` and `[restricted]`.**
  - The bundled `bars` plugin owns them, with no host guarantee. Plugins are trusted code, and replacing the bar is the point.
  - This reverses a sentence in #410's current text.
- **Toasts are a plugin.**
  - Host notices go through `makima.notify`, which already exists as the mirror of `vim.notify`.
  - The bundled `toasts` plugin installs the handler.
  - The widget is called *toast* (`makima.ui.toast`). "Notifications" already means terminal notifications here (`event_loop/notify.rs:169`, `makima-config/src/lib.rs:528`).
- **Bar state reaches Lua through frontend view snapshots.**
  - The TUI publishes per-agent and per-session view snapshots, plus change events.
  - This is because several values exist only in the TUI's projection: retry info, per-chat context and cost, the chat on screen (including the task picker preview), auto-scroll, restoring, and the input prefix.
  - Lifting them into the core projection is later #159 work.
- **One PR, built in four phases, in this order:**
  1. toasts
  2. the bar widget and view data
  3. a parity port and deleting the Rust bars
  4. the new layout

  Each phase is one or more commits. Intermediate commits need not pass CI. The final commit must pass everything, and the phase 3 commit must pass the parity checks (AC.12).

**Non-goals:**
- Mode labels and colours in Lua (#401), and prompt prefixes in Lua (#407). The host's resolved mode label and colour, and the input prefix, are exposed as data instead.
- Menus or pickers in Lua. The Rust mode, thinking and permission menus stay; plugins open them through actions.
- ACP or SDK rendering of bars and toasts.

**Touch points, by crate.**

makima-lua:
- New: `src/api/ui/{toast,bar,view}.rs`.
- `src/api/top.rs` (`makima.notify`)
- `src/api/util/command.rs` (`UiAction`, `BuiltinAction`, the `StatusContent*` types)
- `src/api/registry.rs` (`unload_order!`)
- `src/loader.rs` (`EventHandle`)
- `src/runtime/{request,worker,plugins}.rs`, `src/lib.rs:31`
- `src/api/autocmd.rs` (the event list), `src/docs.rs`, `src/docs_render.rs`, `src/ui_sink.rs`

makima-ui:
- Deleted: `src/components/status_bar.rs`.
- New: `src/components/{bar,toasts}.rs`, `src/git_branch.rs` and `src/event_loop/toast_timers.rs`.
- Changed:
  - `src/app/{mod,view,mouse,mode,session,image_paste}.rs`
  - `src/click.rs`, `src/components/mod.rs` (`RetryInfo`)
  - `src/event_loop/{ui_actions,notify,usage,spawn,lifecycle,wake,commands,runtime,startup}.rs` and `src/event_loop.rs`

Elsewhere:
- `src/cmd/tui.rs:427`, `src/architecture_tests.rs`
- `makima-docgen/src/gen_commands.rs:23,252`
- `makima-acp/src/server/tests.rs:406`
- `src/print/tests.rs`, `src/sdk_mode/tests.rs`, `tests/frontend_parity.rs`

Plugins and docs:
- New `plugins/bars` and `plugins/toasts`.
- Changed: `plugins/usage`, `plugins/goal`, and every caller of `makima.ui.flash` (including `plugins/lib/makima/list_picker.lua`).
- Removed: `plugins/lib/makima/toast.lua`.
- Generated docs, `AGENTS.md`, and `makima-lua/src/api/AGENTS.md`.

## Implementation Plan

### Phase 1: Toast widget, `toasts` plugin, host notices through Lua

1. **Toast store and API** (`makima-lua/src/api/ui/toast.rs`)
   - **Store.** `ToastStore` is a plugin registry, modelled on `StatusContentStore` (`api/ui/mod.rs:63`) and `ClickRegions` (`:123`).
     - Entries are keyed by a host-allocated `u32` id. Each holds the owning plugin, an `epoch: u32`, a data-only `ToastSpec`, and an insertion sequence.
     - `on_close` is stored as a `RegistryKey` in the store, never in the handle.
     - It implements `PluginRegistry` (`api/registry.rs:26`) and joins `unload_order!` (`:61-79`). Unload removes the plugin's toasts without calling `on_close`, and releases their keys in `settle` through `release_keys`.
   - **Publishing.** A `ToastSnapshot { entries, generation }` goes out through a writer/reader pair modelled on `StatusContentWriter`/`StatusContentReader` (`api/util/command.rs:94,80`).
     - Every mutation publishes inline, before the API call returns. Entries are `Arc`s, so a publish only clones pointers. Publishing inline means changes made inside autocmd tasks, deferred callbacks and `on_close` reach the frontend at once.
     - The reader is wired wherever `status_content_reader` is: `loader.rs:593`, `event_loop/spawn.rs:59,316`, `src/cmd/tui.rs:427`, `runtime/plugins.rs:266-269`.
     - The writer has an `AtomicBool` "renderer attached", which the TUI sets when it takes the reader.
   - **`makima.ui.toast(spec)`** returns `(Toast, nil)` or `(nil, err)`.
     - `ToastSpec` fields:
       - `level = "info" | "warn" | "error"`, default `info`
       - `title?: string`
       - `body`: a string, or `{{text, style?}...}` (theme token or `#rrggbb`)
       - `timeout_ms?: integer`: absent or 0 means it stays open
       - `dismissible = true` by default
       - `scope = "global" | { session = id }`, default `"global"`
       - `on_close?: function(reason)`
     - Because `on_close` is a function, `ToastSpec` gets a manual `FromLua` using `from_lua_data` plus `reject_unknown_callbacks` (`api/tool/hint.rs` `PromptHintSpec`).
     - Without a renderer, it returns `(nil, NO_UI_ERR)` (`ui_sink.rs:8`).
   - **Handle.** `Toast` is a `lua_class!` userdata holding only `{id}`. Its method style follows `WinHandle` (`api/ui/win.rs:17-62`), but it has no `Drop`: dropping the handle leaves the toast open.
     - `:update(partial)` merges the fields given, bumps `epoch` on every call, and replaces `on_close` if one is given.
     - `:close()` removes the toast and fires `on_close("closed")`.
     - `:id()` returns the id.
     - On a closed id, the methods return `(nil, "toast closed")`.
   - **Frontend events.**
     - The request is `Request::ToastEvent { id, event: Dismissed | Expired { epoch } }` (`runtime/request.rs`). It is handled next to `ClickRegion` (`runtime/worker.rs:781-807`) and sent through `EventHandle::toast_event` (`loader.rs`, next to `click_region` at `:830`). The exhaustive match in `test_support.rs:256` gains an arm.
     - The worker ignores the event when the id is gone.
     - It also ignores `Expired` when `epoch` differs, so a stale expiry never closes content that was updated after it.
     - `Dismissed` ignores the epoch, so `×` closes a toast even while it updates faster than the click round trip.
     - Otherwise the worker removes the toast, publishes inline, and runs `on_close("dismissed" | "timeout")`.
   - **Callbacks.** `on_close` always runs as a detached `Function::call_async` task under the gate, never inline (including for `:close()`).
     - The plugin generation of the owner is captured when the callback is queued. The task first checks that the owner is alive *and* still at that generation (`orchestration::plugin_authority(..)`). A callback queued before an unload or reload therefore never runs in the new copy.
     - The key is released afterwards.
   - **Registration.** Through `lua_table!`, using `extend "makima.ui"` (`api/ui/mod.rs:1173`), plus `docs.rs`.

2. **Frontend rendering and lifetime** (`makima-ui/src/components/toasts.rs`)
   - **Visible toasts.** `App` holds `toasts: Watch<ToastSnapshot>`, polled in `tick_at` (`app/mod.rs:4219`). Visible toasts are the global ones plus those scoped to the focused session.
   - **Stack layout.**
     - The stack is anchored top-right, on the row below the top bar's row. Until phase 3 that is the Rust top bar; after phase 3 it is the top row of the bar widget.
     - The newest toast sits on top. Stacking stops when the content area is full.
     - Width is the widest wrapped line plus borders. It is capped at half the frame, with a 24-column minimum. Frames narrower than 48 columns use full width minus one margin column.
     - The body wraps to at most 5 lines; the fifth ends with `..` if text remains.
     - The border is rounded, the title sits in the top border, and `×` sits in the top-right corner when the toast is dismissible.
     - The level picks the border and title style: `info` uses `status_dim`, `warn` uses `warning`, and `error` uses `error`, all through `theme::style_by_name` (`theme.rs:419`).
   - **Ordering inside `App::view`** (`app/view.rs`). This fixes the modal, menu, selection and zone interactions.
     1. Compute the stack layout once, before `register_zones` (`view.rs:102`). Pass its union rect into `register_zones` as an overlay. Selection then cannot start under a toast, and the single rect stays within `ZONE_CAP` (`selection.rs:85`).
     2. For each toast, register `hits.surface(Surface::Toasts, rect, false)`, then push `ClickTarget::Toast(id)` for its rect and `ClickTarget::ToastClose(id)` for its `×` cell. One surface per toast means the gaps beside narrower toasts still reach what is below. Do this after the modal and menu hits, so the later push wins (`click.rs:103`).
     3. Draw the toasts after `apply_selection` (`view.rs:105`), so no highlight paints over them.
   - **Mouse gates** (`app/mouse.rs`).
     - `left_down` (`:200-209`) already lets a press through when `hits.surface_at(pos)` is `Some`, so `Surface::Toasts` passes the modal gate without closing the modal.
     - The menu gate (`:212-224`) treats `Toast`, `ToastClose` and `Surface(Toasts)` as owned, so the menu stays open.
     - `ToastClose(id)` sends `toast_event(id, Dismissed)`. `Toast(id)` is consumed and does nothing.
   - **Hover freshness.**
     - `App` remembers the last pointer position.
     - After each render, it recomputes `hover` from that position (`hits.target_at`). Hover is also updated on `Moved` (`mouse.rs:157-165,381-388`).
     - On `Event::FocusLost` it clears both hover and the remembered position. Focus events are enabled (`terminal.rs:379`, `event_loop/input.rs:31-35`).
     - So a toast that slides under a still pointer does not stay pinned, and neither does one when the terminal loses focus.
     - A pointer that leaves the terminal without a focus change, or any case on Windows (no focus events), keeps hover until the pointer moves. This is an accepted residual (see Risks).
   - **Lifetime belongs to the frontend.** A pure `ToastTimers` in `event_loop/toast_timers.rs` is owned by the `EventLoop`.
     - Each deadline is keyed by `(id, epoch)`. It is armed when that pair is first *visible* (rendered for the focused session) with a non-zero `timeout_ms`, and re-armed on every new epoch. Updating a toast therefore restarts its timer, as a new flash does today (`status_bar.rs:126-129`).
     - A background session's notice waits until it is seen.
     - `tick(now, visible, hovered) -> Vec<(u32, u32)>` returns the expired pairs.
     - A hovered toast never expires. Its deadline restarts at `now + timeout_ms` when the hover ends.
     - The event loop sends `Expired` for each expired pair. Latency is bounded by `IDLE_POLL` (100 ms, `event_loop.rs:550-562`).

3. **Host notices through `makima.notify`**
   - **Contract.** `makima.notify(msg, level?, opts?)` with `opts = { title?, key?, timeout_ms?, session_id?, agent_id? }`. Extend `NotifyOpts` (`api/top.rs`).
     - It returns `(true, nil)`, or `(nil, err)` instead of raising when `validate_plugin_effect` fails (`top.rs:159`). This follows the error-pair convention, and means migrated `flash` call sites inside timers or async continuations cannot start raising.
     - In `deliver_notice` (`top.rs:181`), a handler that returns `false` declines, and so does one that raises. Either way the default path runs.
   - **Default path.** `UiAction::Flash(String)` (`command.rs:640`) becomes `UiAction::Notice { text, level }`.
     - `UiSink::render`'s default (`ui_sink.rs:16`) and `HeadlessUi::notify` (`:36`) print as today.
     - The TUI arm (`event_loop/ui_actions.rs:64`) only logs at the matching tracing level. It never posts back to Lua, so there is no loop when no handler is installed. Its old `EventLoop::notify` (`:15`) routes host notices through step 3's host path.
   - **Remove `makima.ui.flash`** (`api/ui/mod.rs:734`).
     - Migrate its 55 bundled call sites (`plugins/**`, including `lib/makima/list_picker.lua`) and every test probe that uses it or `UiAction::Flash`: `makima-ui` (`event_loop/tests/{targets,turns,focus}.rs`, `app/tests/mouse.rs`, `agent/runtime_tests.rs`), `makima-lua/tests`, `src/print/tests.rs`, `src/sdk_mode/tests.rs`, `tests/frontend_parity.rs`, `makima-acp/src/server/tests.rs:406`. Also cover `makima-ui/src/event_loop/tests/{notify,runtime}.rs`, `makima-ui/src/app/tests/mod.rs`, and the makima-lua `src` tests (`api/agent/handles/mod.rs:700-738`, `api/autocmd.rs:817-880`, `loader/tests.rs`).
     - Fix the doc examples that call it: `api/session.rs:427`, `api/tool/command.rs:611`, `api/ui/buf.rs:246`, `docs_render.rs:257`, `api/ui/mod.rs:1024`, and the prose at `top.rs:131-141,221-237`.
   - **Host-originated notices.**
     - `App::flash` (`app/mod.rs:1175`) and the direct `status_bar.flash` calls (`app/image_paste.rs`, `app/session.rs:371`) become `App::notify(Notice)`.
       - `Notice { text, level, key: Option<&'static str>, agent: Option<AgentId>, timeout: Option<Duration> }` has constructors `info`, `warn` and `error`.
       - Each call site picks a level. Failures (copy, image paste, `cd`, config and storage errors) are `error`, warnings are `warn`, and the rest are `info`.
       - Every host notice except the run error sets `timeout` to `flash_duration` (`makima-config/src/lib.rs:955`), so expiry keeps today's lifetime whatever the level.
     - `App` pushes notices onto an outbox. The event loop drains it after each update and calls `EventHandle::notify(session_id, notice)`. That posts a new `Request::Notify`, and the worker runs `deliver_notice` with plugin `"makima"`.
     - These go the same way:
       - `EventLoop::notify` (`ui_actions.rs:15`) and `Wake::Warn` (`event_loop.rs:597`, `event_loop/wake.rs:139`)
       - `InternalEvent::StorageFlash` (`event_loop.rs:717`, `event_loop/commands.rs:380`)
       - `flash_notices` (`event_loop/startup.rs:143`) and `event_loop/runtime.rs:528,600`
       - the file picker and completion flashes (`app/mod.rs:4279-4291`)
       - `warn_host` (`top.rs:164`)
     - **Run errors.** The root run error (`ChatEventResult::Error`, `app/mod.rs:3434`) and compaction failure (`:3450`) become `Notice::error(..).key(RUN_ERROR_KEY).agent(root_id)` with no timeout.
       - `Status::Error` remains as state for exit codes, but nothing renders it in the bar.
       - Delete `StatusBar::{flash, flash_text, clear_flash, clear_expired_hint}` and the flash rendering (`status_bar.rs:126-185,436-453`).
       - The `writer_warning` and storage notices stay in the Rust bar until phase 3.
   - **Double Esc.** `flash_duration` still sets the double-Esc window (`app/mod.rs:2698`). The "press esc again" hint becomes `Notice::info(..).key(ESC_HINT_KEY)`.
   - **Tests.** `#[cfg(test)]` adds `App::notices() -> &[Notice]`, a record the drain leaves alone.
     - It replaces `flash_text()` (`app/mod.rs:1188`, `status_bar.rs:131`) in the 54 assertions across 16 files. That includes the event-loop tests, where the outbox is drained.

4. **The bundled `toasts` plugin** (`plugins/toasts/init.lua`, `tests/spec.lua`)
   - **Handler.** It installs `makima.set_notify_handler`.
   - **Scope and keys.**
     - A host notice is scoped to `{ session = opts.session_id }`. A plugin notice without `session_id` is global.
     - The effective key is `opts.key` (or `"notice"` when absent) joined with the session id, and with `opts.agent_id` when present.
     - An open toast with that key is updated with `handle:update`, which restarts its timer. Otherwise a new toast opens.
     - So within a session, a plain notice replaces the previous one, as flash does today. Sessions never overwrite each other, and one agent's `run_error` never replaces another's.
   - **Timeout.** It is `opts.timeout_ms`. If that is absent, `info` and `warn` use the plugin option `timeout_ms` (default 4000), and `error` stays until closed.
   - **Run errors.** A toast whose key is `run_error` closes when the agent named in `opts.agent_id` starts a turn: a `TurnStart` whose `ev.agent:id()` matches.
   - **Headless.** If `makima.ui.toast` returns an error, for example headless, the handler returns `false`, and the default path prints the notice.
   - **Closed handles.** If `handle:update` returns `toast closed`, because the toast was closed while its `on_close` is still pending, the plugin opens a new toast.
   - **Removal.** Delete `plugins/lib/makima/toast.lua` and `makima-lua/tests/lua_api/toast.rs`. Rewrite the `set_notify_handler` doc example (`top.rs:234`).

### Phase 2: Bar widget, view data, actions

0. **Test harness.** Extend the event-loop fixture (`event_loop/tests/mod.rs:637-660`) so a test can run with:
   - the host's real bar and toast readers
   - the `FrontendViewStore`
   - chosen bundled plugins from `BUNDLE` (already a makima-ui dev-dependency)

   Add a helper that waits for a publish: `poll_until` on the reader generation, or `wait_for_worker_barrier_for_test`. Log assertions use `tracing::subscriber::with_default` with a `tracing_subscriber::fmt` writer into a shared buffer, which needs no new dependency.

1. **Bar items API** (`makima-lua/src/api/ui/bar.rs`, registered as the nested `makima.ui.bar` the way `makima.api.mode` is, at `api/mode.rs:189` and `api/mod.rs:75`)
   - **Calls.**
     - `makima.ui.bar.set(id, item)` returns `(true, nil)` or `(nil, err)`.
     - `makima.ui.bar.clear(id?)` clears one item, or with no id, all of the caller's items.
     - Items are keyed by `(plugin, id)`.
   - **`BarItem` fields.** It needs a manual `FromLua`.
     - `bar = "top" | "bottom"`, `side = "left" | "right"`, `order: integer`
     - `content`: a string, or a list of spans, each one of:
       - `{text, style?}`
       - `{spinner = true, style?}`
       - `{countdown_to = unix_ms, style?}`, which renders `Ns`
       - `{elapsed_since = unix_ms, style?}`, which renders `Ns`, `MmSs` or `HhMm` (port `disconnected_label`, `status_bar.rs:527`)
     - `style?` is the default span style.
     - `priority = 0` by default; higher is kept longer.
     - `truncate = "start" | "end" | nil`. `start` keeps the tail, `end` keeps the head, and `nil` means all or nothing.
     - `min_width = 0` by default.
     - `pinned = false` by default.
     - `scope = "global" | { session = id } | { agent = AgentRef }`, default `"global"`.
     - `provider_scoped = false` by default.
     - `on_click?: function()`
   - **Authority.**
     - `set`, `update` and `clear` need trusted authority, so delegated tool handlers get `(nil, err)`.
       - Add an `AgentApiError::TrustedAuthorityRequired` variant with its own message, and a sibling check next to `require_trusted_authority` (`api/timer.rs:215`). The timer variant and its callers (`timer.rs:260`, `top.rs:86`, the const test at `tests/agent_handles/authority.rs:2594`) stay unchanged.
       - Usage's `makima.usage.on_change` callbacks run under `TaskScope::delivery` and must still pass. A test covers this.
     - `scope.agent` must be an `AgentRef` userdata; a plain id string is rejected.
       - `agent_views` hands any non-delegated plugin a ref to every agent, so the only gate on an agent scope is that the caller is not delegated. This is stated plainly, and it replaces `set_root_status_content`'s TUI-root check (`api/ui/mod.rs:1035-1050`).
   - **Agent closure.** On `AgentClosed`, `BarStore` drops that agent's items and their click keys. This happens in the existing arm (`runtime/worker.rs:814-825`) and replaces `StatusContentStore::clear_root`.
   - **Clicks.** `on_click` keys live in `ClickRegions`, now keyed by `(plugin, item id)`. Each item gets a stable `u32`.
   - **Publishing.**
     - `makima.ui.bar.update(batch)` takes `{ [id] = item | false }`. `false` clears that item, and the whole batch is published once.
     - A batch is atomic: one invalid item rejects the whole batch with `(nil, err)`, naming the item id and the field path, and nothing changes.
     - Each `set`, `update` or `clear` call publishes inline, exactly once, before returning. Entries are `Arc`s.
     - Inline publishing keeps the usage acknowledgement right: usage's `on_change` runs inline in `ProviderUsageChanged` (`runtime/worker.rs:863-882`), before the acknowledgement reads the writer generation.
     - A `BarSnapshot { items, generation }` replaces `StatusContentStore`, `StatusContentSnapshot`, `StatusEntry`, `set_status_content` and `set_root_status_content` (`api/ui/mod.rs:63,1013-1070,1202-1254`; `command.rs:52-115`). This is a clean break, with no aliases.

2. **Frontend bar layout** (`makima-ui/src/components/bar.rs`)
   - **`layout_bar(items, width) -> Vec<Placed>`** is a pure function.
     - **Filtering.** Visible items are:
       - global ones
       - `session` items equal to the focused session
       - `agent` items equal to the rendered chat's agent (`resolve_render_chat`, `app/view.rs:218`, so the task picker preview counts)

       Provider-scoped items are hidden while suppression is on.
     - **Ordering.** Ascending `order`, with ties broken by plugin name and then id. The left side starts at the left edge. The right side ends at the right edge.
     - **Spacing.** Both edges are flush (see "As built"):
       - no padding before the first left item
       - one space between items on the same side
       - one space between the sides, when both have items; any spare width widens this gap
       - no padding after the last right item
     - **Fitting.** One pass visits items in ascending priority (on ties, the innermost item first) and stops as soon as the line fits.
       - A `truncate` item first shrinks toward `min_width`, using `truncate::ellipsize_start`/`ellipsize_end` with `".."` (`components/truncate.rs`). If the line still overflows, it is hidden before the pass moves on.
       - Any other item is hidden.
       - So a higher-priority item never loses width while a lower-priority one is still shown.
   - **Rows.**
     - A bar reserves its row while the snapshot holds *any* item for that bar, in any scope, including suppressed ones. Switching focus or session, or provider suppression, therefore never makes a row jump.
     - The top bar still yields to `MIN_CHAT_ROWS` (`view.rs:135`, `split_layout.rs:9`). When it gets no row, its `pinned` items join the bottom bar as the outermost items on the same side.
   - **Styles and animation.**
     - Spans render through `theme::style_by_name`. Add the missing arms (`theme.rs:419-492`, fields `:552-564`): `status_notice`, `status_retry_error`, `status_retry_info`, `mode_bash`, `mode_build`, `mode_plan`, `mode_custom`.
     - Spinner spans render `spinner_frame`.
     - `App::cadence` (`app/mod.rs:4297-4323`) claims `Cadence::SPINNER` while a visible item spins, and `Cadence::after` to the next whole second while one counts.
   - **Clicks and hover.**
     - Clickable items push `ClickTarget::BarItem(u32)`. They dispatch through `Request::ClickRegion` (`app/mod.rs:1518`, `loader.rs:830`).
     - A hovered clickable item is underlined.
   - **No interim wiring.** Phase 2 does not draw `BarSnapshot` items through the Rust `StatusBar`. Between the phase 2 and phase 3 commits, usage and goal items do not render. Phase 3 wires the rows.
   - **Suppression.**
     - `suppress_status_content` becomes `suppress_provider_items`. It hides only `provider_scoped` items.
     - It keeps the generic acknowledgement from `1af44b6b2` (`event_loop/usage.rs:79-126`, `lifecycle.rs:274`), keyed by the `BarSnapshot` generation.

3. **View data** (serde types in `makima-lua/src/api/ui/view.rs`, produced by the event loop)
   - **`AgentView`** has one entry per chat:
     - `session_id`, `agent`, `name`, `subagent`, `finished`
     - `status = "idle" | "streaming"`
     - `model { id, switch_queued }`, porting `view.rs:541-562`
     - `thinking` (the serialized `ThinkingConfig`), `thinking_supported?`, `fast`, `workflow`
     - `mode { id, label, color }`, where `color` is the hex of `effective_mode_color` (`app/mode.rs:236`)
     - `context { size, window }`, `cost?`
     - `retry? { message, attempt, deadline_ms }`
     - `auto_scroll`, `closed`
   - **Retry deadline.** `RetryInfo` (`components/mod.rs:246`) gains `deadline_ms`, a wall clock taken when it is created. The view never converts an `Instant`, so its value stays stable.
   - **`SessionView`:**
     - `session_id`, `focused`, `title`
     - `displayed_agent`, `active_agent`
     - `yolo`, `restricted`
     - `storage { connected, since_ms?, refusal? }`
     - `save_error?`, from `sync_writer_warning` (`app/session.rs:94`)
     - `cwd`, `branch?`
     - `total_cost?`, `chat_count`, `running_tasks`
     - `tasks_key`, the label of `key::TASKS` (`keybindings.rs:149`)
     - `input_prefix?` (`"bash"` when `is_bash_input`, `app/mode.rs:228`)
     - `restoring`
   - **Building.**
     - Views are built only for runtimes whose update or tick returned dirty. Each is compared with the previous one before anything is cloned, so a clean frame allocates nothing (the pattern of `emit_status_changes`, `event_loop/notify.rs:149-205`).
     - Results land in a `FrontendViewStore`: an `ArcSwap` that the UI writes and Lua reads.
   - **Events.**
     - Changed views fire `AgentViewChanged` (`fire_agent_autocmd`, `loader.rs:878`) and `SessionViewChanged` (`fire_autocmd`). `ev.data` is the view.
     - A chat that disappears fires once with `closed = true`.
   - **Branch.** `BranchWatcher`, `watch_branch`, `detect_branch` and `find_git_dir` (`status_bar.rs:102,614-667`) move to `makima-ui/src/git_branch.rs`. It is polled per runtime, and `branch` is separate from `cwd`.
   - **Reads.**
     - `makima.ui.agent_view(agent_ref)` and `makima.ui.session_view(session_id?)` read the store synchronously. `session_view` defaults to the focused session.
     - `makima.ui.agent_views(session_id?)` and `makima.ui.session_views()` list every published view (all sessions when the id is nil). A plugin that loads or reloads after views were published can seed itself without waiting for a change.
     - **Agent refs.**
       - `LuaAgentRef` needs a manager handle as well as an id (`api/agent/handles/mod.rs:117-122`). So `FrontendViewStore` keeps the UI's `makima_agent::AgentRef` (the one passed to `fire_agent_autocmd`, `loader.rs:878`) next to each `AgentView`.
       - Since the view stays serde and cannot carry userdata, `agent_view` and `agent_views` return entries `{ view, agent }` through a manual `IntoLua`.
       - Stored refs are dropped when a view closes, because `AgentRef.terminal` keeps the node's snapshot alive.
     - With nothing published, they return `(nil, NO_UI_ERR)`.
   - **Event list.** Add both events, and the undocumented `SessionStatusChanged`, to the list at `api/autocmd.rs:521-570`.

4. **Actions**
   - **Signature.** `makima.ui.action(name, opts?)`, where `opts.anchor` is one of the caller's bar item ids.
   - **New variants.** `BuiltinAction` gains `ModeMenu`, `ThinkingMenu`, `PermissionMenu` and `ResumeAutoScroll` (`command.rs:598-613`). Update the name list in the docs (`api/ui/mod.rs:768-772`).
   - **Transport.** It becomes `UiAction::Builtin { action, anchor: Option<u32> }`.
   - **Anchoring.**
     - `toggle_{permission,mode,thinking}_menu` (`app/mod.rs:1757,1769,1804`) take an anchor `Rect`, found with `hits.rect_of(ClickTarget::BarItem(id))`.
     - With no anchor, or one that is off screen, the menu opens at the bottom-left above the bottom bar.
     - The menu remembers its anchor target. `left_down` (`app/mouse.rs:212-224`) then closes it when the press lands on that target, instead of naming chip variants. That press does not dispatch the item's `on_click`.
   - **Model picker.** The model chip's plan-form cases (`app/mod.rs:1502-1510`) move into `run_builtin(ModelPicker)`.
   - **Auto-scroll.** `ResumeAutoScroll` calls `active_chat().enable_auto_scroll()`.

5. **Migrate the two existing users.**
   - Usage publishes one item: global scope, bottom bar, right side, `provider_scoped`, `truncate = "end"`. Its spans keep their authored spacing.
   - Goal publishes `{ scope = { agent = root } }` in `#FFD700`.

### Phase 3: Parity port

0. **Capture golden output.** Before deleting `status_bar.rs`, render the fixtures of `full_context` (`status_bar.rs:773`) and `status_bar_puts_changing_items_inside_the_steady_ones` (`:806`). Also cover the top bar tests (`app/tests/subagents.rs:670-745`). At 200 columns, record the visible text (whitespace runs collapsed) and the click targets left to right, each with its covered text trimmed. Today's rects are pushed in a different order (`status_bar.rs:461-516`) and include leading spaces. Keep these as constants for the parity tests. Narrower widths are not captured: there the parity tests assert only the two worked strings and the guarantees, because today's 40-column output differs on purpose.

1. **The `bars` plugin** (`plugins/bars/init.lua`, `tests/spec.lua`)
   - **Inputs.** It keeps items for every agent and session, driven by `AgentViewChanged` and `SessionViewChanged` (views already carry the config, so `ConfigChanged` is not needed). At load it seeds from `session_views` and `agent_views`. Each event publishes through one `bar.update` batch.
   - **Bottom bar today, left side:**
     - mode: `[BASH]` in `mode_bash` when `input_prefix == "bash"`
     - spinner: one cell, the glyph while streaming or restoring, blank while idle. With its separator it takes today's two-cell slot.
     - `auto-scroll paused`
     - retry
     - storage notice
     - save error
   - **Bottom bar today, right side:**
     - figures, as three items that hide whole instead of shrinking to `..`: context (`12.0k/200.0k (6%)`), chat cost (`$0.250`), and `Σ$x` (only with more than one chat)
     - plugin items
     - model
     - thinking: ported from `ThinkingConfig::status_label` (`makima-providers/src/types.rs:554`), with the `?` and `[thinking: off]` rules
     - `[fast]`, `[workflow]`, `[restricted]`
     - permission (`pinned`)
   - **Top bar today.**
     - Left: the chat badge (`[name]`, or `[↳ name]` in `accent` for a subagent), then the tasks hint built from `tasks_key`.
     - Right: `cwd:branch`.
     - Priorities: the badge and tasks hint 50, never truncated. `cwd:branch` is 10, with `truncate = "start"` and `min_width = 0`, so as today it takes whatever the left side leaves (`app/view.rs:261-263`).
   - **Clicks.** Items call `model_picker`, `thinking_menu`, `mode_menu`, `permission_menu`, `tasks` and `resume_auto_scroll`.
   - **Priorities** (lowest first) reproduce today's guarantees under the single-pass fit:

     | Priority | Item | Truncate |
     | --- | --- | --- |
     | 5 | notices | `end` |
     | 10 | model | `start`, `min_width` 8 |
     | 20 | plugin items | `end` |
     | 22 | Σ | none |
     | 25 | chat cost | none |
     | 30 | context | none |
     | 35 | retry | `end` |
     | 40 | auto-scroll, thinking, `[fast]`, `[workflow]`, `[restricted]` | none |
     | 50 | mode, spinner | none |
     | 60 | permission | none |

     Worked examples, using the `status_bar.rs` test fixture (`context()`: mode `build`, model `test-model`, context 12k of 200k, cost 0.25, permission `[normal]`):
     - **58 columns, plugin `PLUGIN`** (`status_bar.rs:919-923`).
       - Natural width is 60, 2 over.
       - The model shrinks to 8: `" build   12.0k/200.0k (6%) $0.250 PLUGIN ..-model [normal]"`.
       - This is byte-identical to today.
     - **40 columns, thinking `high`, restricted** (`:892-904`).
       - Natural width is 73.
       - The model shrinks, then hides. Cost hides, then context hides.
       - Result: `" build      [high] [restricted] [normal]"`.
       - Today's guarantees hold: no cost, and `" [high] [restricted]"` stays adjacent. Unlike today, the mode stays visible; today it is squeezed out.
     - **The model guarantee, restated:** the model keeps at least 8 columns, and its tail, while any lower-priority item is shown.

2. **Wire `components/bar.rs` rows** into `compute_layout` (`app/view.rs:118`).

3. **Delete the Rust bars and their state.**
   - `StatusBar`, `StatusBarContext` and `UsageStats`
   - `render_status_bar` and `render_top_bar` (`app/view.rs:230-290,541-610`)
   - the chip `ClickTarget`s (`click.rs:57-64`)
   - the label constants
   - Move the layout unit tests that still apply to `bar.rs`, and the label tests to the `bars` spec.

4. **Parity checks at the phase 3 commit.** This commit is the checkpoint that proves the port is faithful before the layout changes. Phase 4 then replaces the parity event-loop tests with the new-layout tests (AC.13).
   - Two worked examples (58 and 40 columns) stay permanently. They live as `layout_bar` table tests in `components/bar.rs` that use the phase 3 item set as a fixture, so the generic fit keeps reproducing today's narrow bars after the layout changes.
   - At 200 columns the golden text and click targets must match exactly, comparing collapsed whitespace and the text each target covers.
   - At narrower widths, the guarantees must hold:
     - the permission chip is never cut
     - figures give way before the settings to their right
     - the model keeps at least 8 columns and its tail while any lower-priority item is shown
     - notices shrink first
     - the 58- and 40-column strings above match exactly

### Phase 4: New layout (#419)

Change only `plugins/bars`, its spec, and the event-loop bar tests: replace the phase 3 parity tests with the AC.13 tests.

**Bottom bar**
- Left side, in order: model, thinking, `[fast]`, context, chat cost (no Σ), spinner (absent while idle), retry.
- Right side, in order, ending at the right edge: `auto-scroll paused`, plugin items (usage, goal), `[workflow]`, mode.
- Priorities, lowest first:

  | Priority | Item | Truncate |
  | --- | --- | --- |
  | 10 | plugin items | `end` |
  | 20 | retry | `end` |
  | 25 | chat cost | none |
  | 30 | context | none |
  | 40 | auto-scroll | none |
  | 50 | thinking, `[fast]`, `[workflow]` | none |
  | 55 | spinner | none |
  | 60 | model | `start`, `min_width` 8 |
  | 70 | mode | none |

**Top bar**
- Left side: chat badge, tasks hint.
- Right side, in order, ending at the right edge: storage notice, save error, `Σ$x` (only with more than one chat), `[restricted]` (`pinned`), permission (`pinned`), `cwd:branch`.
- Priorities, lowest first:

  | Priority | Item | Truncate |
  | --- | --- | --- |
  | 10 | tasks hint | none |
  | 20 | Σ | none |
  | 30 | notices | `end` |
  | 40 | cwd | `start`, `min_width` 8 |
  | 50 | badge | none |
  | 60 | restricted, permission | none |

Steady items (model, mode, permission and cwd) sit at the outer edges, and items that change sit inward.

## Acceptance Criteria

- **AC.1: Toast API.**
  - `makima.ui.toast` opens a toast; `:update` changes it in place and bumps its epoch; `:close` removes it.
  - `on_close` fires exactly once, as a detached task, with `"closed"`, `"dismissed"` or `"timeout"`.
  - An `Expired` with an old epoch, or any event for a gone id, changes nothing.
  - `Dismissed` closes the toast whatever its epoch.
  - An `on_close` queued before its owner unloads never runs.
  - Unloading the owner removes its toasts without `on_close` and frees the keys.
  - Without a renderer, the call returns the no-UI error.
  - A closed handle's methods return an error pair.
- **AC.2: Toast rendering and input.**
  - The stack sits top-right under the top bar row, newest first.
  - Bodies wrap to 5 lines and end in `..` when cut.
  - Width caps at half the frame, with the narrow fallback.
  - The border and title use the level's style, and `×` shows only when dismissible.
  - With a modal or menu open, a toast draws on top, and `×` dismisses the toast while the modal or menu stays open.
  - A body press starts no selection and reaches nothing below.
  - Selection highlight never paints over a toast.
  - Only global toasts and toasts for the focused session show.
- **AC.3: Toast lifetime.**
  - A timed toast expires at its deadline.
  - An update restarts the deadline, even when the timeout is the same.
  - A hovered toast does not expire, and it restarts its full timeout when hover ends.
  - Stale hover does not pin a toast: after a re-render under a still pointer, and after focus loss (including the renders that follow it).
  - A toast with no timeout stays until `×` or `:close`.
  - A background session's toast starts its timer only once it is visible.
- **AC.4: Notices go through Lua.**
  - Each former host flash reaches `makima.notify` with its level, key, `session_id`, `agent_id` and timeout.
  - A handler that returns `false` or raises falls through to the default path.
  - With no handler, the TUI renders nothing and logs the notice at its level, without re-posting. Headless prints it.
  - `makima.notify` returns an error pair instead of raising on an expired invocation.
  - `makima.ui.flash` is gone, and no bundled plugin calls it.
  - The bottom bar never shows a notice or the run error.
- **AC.5: `toasts` policy.**
  - Plain notices in one session replace one another, and notices in different sessions do not.
  - Keyed notices update their own toast and restart its timer.
  - `info`/`warn` use the timeout, and `error` stays.
  - A `run_error` toast closes when its own agent starts a turn, and another agent's turn does not close it.
  - With no UI, the handler declines.
- **AC.6: Bar API.**
  - `bar.set` validates its fields and names the field path in errors.
  - Items are keyed by `(plugin, id)`.
  - `bar.clear` works, unloading clears a plugin's items, and `AgentClosed` drops agent-scoped items and their keys.
  - Delegated handlers are refused with a bar-specific message, and an agent scope given as a plain id string is rejected.
  - Usage's `on_change` callback can still set its item.
  - Scopes filter by the rendered chat (including the task picker preview) and the focused session.
  - `on_click` dispatches, and a hovered clickable item is underlined.
  - `set_status_content` and `set_root_status_content` no longer exist.
  - Each `set`, `update` or `clear` call publishes exactly once, inline. A batch `update` publishes once for all its items.
  - A `bar.set` inside an autocmd task reaches the frontend without any further request.
  - The usage acknowledgement's generation includes the items its `on_change` set.
- **AC.7: Bar layout.**
  - `layout_bar` respects side, order, tie-breaking and spacing.
  - The spacing rules hold: no padding before the first left item, one space between items, one between the sides (widened by spare width), and none after the last right item.
  - The fit never shrinks or hides a higher-priority item while a lower one is shown.
  - `start` and `end` truncation and `min_width` behave as specified.
  - A bar with any items keeps its row across focus and session switches and provider suppression; a bar with none takes no row.
  - Pinned top items move to the bottom bar when the top bar has no row.
- **AC.8: Dynamic spans.**
  - The spinner claims `Cadence::SPINNER` only while visible.
  - Countdown and elapsed spans tick each second.
  - An idle bar requests no frames.
- **AC.9: View data.**
  - `agent_view` and `session_view` return the documented fields correctly for main and subagent chats, the task picker preview, bash input, retry, storage outage, save error, yolo and restricted.
  - `agent_views` and `session_views` list every published view, so a plugin loaded late seeds the same items an early one built from events.
  - Events fire once per real change. None fire on an unchanged update or during a retry countdown.
  - A closed chat fires one `closed` view.
  - Headless reads return the no-UI error.
- **AC.10: Actions.**
  - The three menu actions open anchored at the named item, and a second press on the item closes the menu without reopening it.
  - A missing anchor falls back to the bottom-left.
  - `model_picker` matches the old chip behaviour during plan forms and plan approval.
  - `resume_auto_scroll` and `tasks` work.
- **AC.11: Suppression.** After a provider change, only `provider_scoped` items hide until the acknowledgement arrives, and the row stays.
- **AC.12: Parity port.**
  - At the phase 3 commit, with `bars`, the golden 200-column text and click targets from phase 3 step 0 match, and the other narrow-width guarantees hold. This is checked by running `just test` at that commit.
  - In the final state, `layout_bar` still reproduces the 58- and 40-column worked examples byte for byte from the phase 3 fixture.
  - In the final state, an architecture test rejects the deleted identifiers and label strings in `makima-ui`.
- **AC.13: New layout.**
  - At 200 columns the bars render in the phase 4 order.
  - Narrow widths drop items in the stated priority order.
  - On a terminal too short for the top bar, `[restricted]` and the permission chip appear at the bottom right.
- **AC.14: Replaceability.**
  - With `bars` disabled, the top bar takes no row. The bottom bar takes a row only for the usage and goal items, which still render.
  - A replacement plugin's items render.
  - With `toasts` disabled, host notices are logged.
- **AC.15: Docs and checks.** These pass: `just gen-docs-check`, `just lint`, `just test`, `stylua --check plugins/`, and `cargo nextest run -p makima architecture_tests`.

## Test Strategy

| Criterion | Named tests and layer |
| --- | --- |
| AC.1 | `toast_open_update_close_fire_on_close_once`, `toast_on_close_runs_detached`, `stale_expiry_is_ignored`, `dismiss_ignores_epoch`, `on_close_skipped_after_owner_unload`, `toast_unload_releases_keys_without_callback`, `toast_without_renderer_returns_no_ui_error`, `closed_toast_methods_error` (makima-lua `api/ui/tests.rs`, through the worker request path) |
| AC.2 | `toasts_stack_top_right_newest_first`, `toast_wraps_to_five_lines_with_ellipsis`, `toast_width_caps_and_narrow_fallback`, `toast_level_styles_and_close_button`, `toast_close_with_modal_open_keeps_modal`, `toast_close_with_menu_open_keeps_menu`, `toast_body_press_starts_no_selection`, `selection_highlight_skips_toasts`, `toasts_filtered_by_focused_session` (makima-ui `app/tests/toasts.rs`, `TestBackend` and mouse) |
| AC.3 | `timers_expire_at_deadline`, `timers_rearm_on_same_timeout_update`, `timers_pause_while_hovered_and_restart_on_leave`, `timers_ignore_sticky`, `timers_arm_on_first_visible` (pure unit tests with explicit `Instant`s); `hover_recomputed_after_render`, `focus_lost_clears_hover_and_pointer` (app tests) |
| AC.4 | `host_notice_reaches_notify_handler_with_opts`, `notify_handler_false_or_error_falls_through`, `tui_notice_without_handler_logs_and_does_not_repost` (event-loop harness with log capture); `notify_expired_invocation_returns_error_pair` (makima-lua); `run_error_is_not_bar_text` (render); `no_bundled_plugin_calls_ui_flash` (makima-plugins test over `PLUGINS`) |
| AC.5 | `plugins/toasts/tests/spec.lua`: `replaces_plain_notices_per_session`, `sessions_do_not_overwrite`, `updates_keyed_notice`, `error_has_no_timeout`, `run_error_closes_only_on_own_agent_turn`, `declines_without_ui`, `reopens_when_update_finds_closed` |
| AC.6 | `bar_set_validates_and_names_field`, `bar_items_keyed_and_cleared_per_plugin`, `bar_unload_clears_items`, `agent_closed_drops_agent_items_and_keys`, `bar_set_refuses_delegated_and_id_string_agent`, `usage_on_change_can_set_bar_item`, `bar_update_publishes_once`, `bar_set_in_autocmd_task_publishes_without_another_request`, `usage_ack_generation_includes_on_change_items` (makima-lua); `bar_scope_follows_render_chat_and_focused_session`, `bar_item_click_dispatches_callback`, `bar_item_hover_underlines` (makima-ui) |
| AC.7 | Table tests in `components/bar.rs`: `spacing_matches_todays_bar`, `orders_sides_and_breaks_ties`, `higher_priority_shrinks_only_after_lower_hidden`, `truncate_start_keeps_tail`, `min_width_floor`, `row_kept_across_scope_switch_and_suppression`, `empty_bar_takes_no_row`, `pinned_items_fall_back_to_bottom` |
| AC.8 | `spinner_claims_cadence_only_when_visible`, `countdown_and_elapsed_tick_each_second`, `idle_bar_requests_no_frames` |
| AC.9 | `late_plugin_seeds_from_view_lists`, `agent_view_fields_for_main_and_subagent`, `session_view_fields_cover_outage_save_error_yolo_restricted`, `view_follows_task_picker_preview`, `view_events_fire_once_per_change`, `retry_countdown_fires_no_view_events`, `closed_chat_fires_closed_view`, `headless_view_reads_error` (event-loop harness) |
| AC.10 | `bar_action_opens_anchored_menu` (per menu), `second_press_on_anchor_closes_menu`, `missing_anchor_falls_back`, `model_picker_action_respects_plan_form`, `resume_auto_scroll_action`, `tasks_action_opens_picker` (app tests) |
| AC.11 | `provider_change_hides_only_provider_scoped_items_until_ack` (port of the usage suppression tests in `event_loop/tests`) |
| AC.12 | `bars_parity_golden_wide`, `bars_parity_58_and_40_columns_exact`, `bars_parity_narrow_guarantees`, `bars_parity_click_targets` (event-loop harness with `bars`, at the phase 3 commit); `layout_reproduces_todays_58_and_40_column_bars` (permanent `layout_bar` fixture tests); `plugins/bars/tests/spec.lua` (`thinking_labels`, `bash_prefix`, `subagent_badge`); `rust_frontends_do_not_own_bar_presentation` (`src/architecture_tests.rs`, modelled on `rust_frontends_do_not_own_usage_presentation` at `:354`) |
| AC.13 | `bars_new_layout_order_wide`, `bars_new_layout_narrow_priorities`, `bars_pinned_fallback_on_short_terminal` |
| AC.14 | `bars_disabled_top_row_absent_and_plugin_items_render`, `replacement_bar_plugin_renders`, `toasts_disabled_notices_logged` |
| AC.15 | The commands listed in AC.15 |

**How tests run.**
- While a phase is in progress, run its tests narrowly. At the phase 3 commit and at the final commit, run `just check`, `just lint` and `just test` in full.
- No test sleeps. Timers take explicit `Instant`s, and Lua round trips wait on reader generations or the worker barrier.
- Tests that need no `toasts` handler simply do not load that plugin.
- After phase 3 and phase 4, a manual TUI pass checks the look, hover and menus. It does not replace the render tests.

## Review Strategy

**Plan review.** This plan gets adversarial, read-only subagent reviews against `plugins/lib/makima/plan_spec.lua` and `PLAN_REVIEWER_PROMPT` (`plugins/task/init.lua`). Every finding is fixed in this file or rebutted to the operator. After any critical or high finding, the plan is reviewed again.

Round 1 returned 5 high, 11 medium and 7 low findings. All are fixed in this revision:
- epoch-keyed timers and events
- toast hit-test, zone and draw order
- session-scoped toasts and keys
- interim bar rendering in phase 2
- a single-pass fit
- the base branch
- row stability
- the view rebuild cost and retry deadline
- agent cleanup and trust
- coalesced publishing
- the test harness and golden strings
- the architecture test and nextest command
- the missing touchpoints
- the `notify` error pair
- hover freshness
- the test notice record
- AC.14's wording
- the toast naming
- detached `on_close`
- per-site levels
- `tasks_key`
- notices that never re-post
- whitespace-collapsed parity

Round 2 returned 2 high, 4 medium and 6 low findings. All are fixed in this revision:
- inline publishing, with `bar.update` batches, instead of the worker-loop flush, which missed autocmd tasks and broke the usage acknowledgement
- a fit that shrinks, then hides, before moving on
- spacing that matches today's bar
- a one-cell spinner
- figures split into items, with the 58- and 40-column strings written out
- epoch checks on `Expired` only
- clearing the remembered pointer on `FocusLost`
- a flat interim slot in phase 2
- `agent_views` and `session_views` for seeding
- a concrete possession check and a trust message for bars
- the `on_close` owner-alive check
- one hit surface per toast
- the remaining probe sites
- reopening when a toast was closed

Round 3 passed (no critical or high findings). The arithmetic for 58, 40 and 200 columns and for the spinner slot was checked by hand. Its medium and lows are fixed:
- `FrontendViewStore` keeps the agent refs, returns `{ view, agent }` entries, and says plainly that agent scope is gated only on not being delegated
- a separate trust error variant
- the generation-checked `on_close`
- top bar priorities for phase 3
- only the 200-column golden output and the two worked strings are asserted
- the stated hover residual
- atomic `bar.update` batches

Revision 4 (operator): one PR instead of four.
- The four parts are now phases of PR #442.
- The interim bar rendering from rounds 1 and 2 is gone, because phase 2 no longer has to ship on its own.
- Parity is a checkpoint at the phase 3 commit, and its 58- and 40-column examples stay as permanent `layout_bar` fixture tests.

**Implementation review.** Two independent `general` subagents audit the work:
- after phase 2: the host primitives (AC.1 to AC.11)
- after phase 4, with all tests passing: the full PR diff against every criterion

They focus on:
- Lua GC `Drop` safety
- callback key release
- epoch races
- event storms
- multi-session scoping

Findings are fixed or rebutted, and the diff is reviewed again until no critical findings remain.

## Documentation Strategy

- **Generated docs (`just gen-docs`).**
  - `lua-api`: `makima.ui.toast`, `makima.ui.bar.*`, `agent_view`/`session_view`, the action names and `anchor`, the new events, `makima.notify`'s return pair and options, and the removal of `makima.ui.flash` and `set_status_content`.
  - `plugins`: `bars` and `toasts`.
  - `configuration`: `flash_duration_ms` now sets how long host notices last and the double-Esc window.
  - `commands`: check `makima-docgen/src/gen_commands.rs:23,252`.
- **Hand-written docs.**
  - Grep `site/docs/content` for "status bar", "flash" and "toast", including `token-economy/_index.md`.
  - `AGENTS.md`: the makima-ui and makima-lua architecture bullets, and the bundled plugin list.
  - `makima-lua/src/api/AGENTS.md`: the "Click contract" now names bar items.
- **Issues.**
  - Rewrite #410: all bar content moves, plus the toast widget and the view data.
  - Rewrite PR #442's title and description so they cover the whole change and close #410, #419 and #437.

  The operator approves outward-facing text.

## Risks, Blockers, and Required Decisions

**Risks**

- **Test churn is large but mechanical.** Keep it in commits of its own, separate from behaviour changes, so the one PR stays reviewable commit by commit. It includes:
  - 54 `flash_text` assertions
  - the `makima.ui.flash` and `UiAction::Flash` probes in five crates
  - 62 status bar unit tests
  - the top bar tests
- **Narrow-width output.** It changes from bespoke arithmetic to the generic fit.
  - AC.12 pins the wide golden output, the 58- and 40-column examples, and the guarantees, not every narrow byte.
  - At 40 columns the mode now stays visible, where today it is squeezed out.
- **Hover without pointer-leave.** Terminals report no pointer-leave without a focus change, and Windows has no focus events (`event_loop/input.rs:38-41`). A toast under a parked pointer stays until the pointer moves. This is accepted.
- **PR size.** One PR covers four phases. Reviewers should read it commit by commit, so each commit message says which phase and which criteria it serves.
- **Startup layout jump.** Rows appear once `bars` first publishes. Row stability covers later switches, but not the first frames after the splash. If the jump is visible, reserve the bottom row while plugins load.
- **One Lua host serves every session.** Toasts, items and views carry session or agent scope. Agent ids are UUIDv7, so they are unique across sessions.
- **View diff cost.** A dirty-only rebuild and compare-before-clone keep clean frames free. The review checks this specifically.
- **Async click race.** A menu anchor may be gone when the action arrives. The fallback position covers that.
- **Dropped guarantee.** A third-party bar plugin can hide `[yolo]`. This is accepted.

**Decisions already made by the operator**

- Semantic widgets for bars and toasts.
- Plugins own `[yolo]` and `[restricted]`.
- Toasts are a plugin.
- Port first, then change the layout.
- The phase 4 layout, with usage among the right-side plugin items.
- Run errors and notices go to toasts.
- One PR (#442), not four.

**Open before phase 1**

- The operator approves the rewritten #410 text and the new description for PR #442, and decides whether to file a separate toast issue that links #159.

## As built (deviations from this plan)

- **Bar rows are wired in phase 2,** alongside the Rust bars, so the click, scope and anchor tests have real rows. Phase 3 then removes the Rust bars.
- **No notice outbox.** `App::notify` posts straight to the Lua `EventHandle`, which the App already holds.
- **`Cadence::paint_in`** drives countdown and elapsed spans, because `Cadence::after` never owes a repaint. Bar cadence counts only the items drawn in the last frame.
- **No `ClickRegions`.** Each stored bar item holds its own handle and click key. A bar call that changes nothing does not publish.
- **No remembered menu anchor.** The existing outside-press rule closes an open menu when its anchor is pressed again.
- **Agent-scoped bar items follow the frontend chat, not the actor.** They are dropped when the chat closes (`chat_closed`) or its session closes, not on `AgentClosed`, because a chat stays on screen after its agent stops.
- **Bar priorities are the phase 4 tables shifted,** +10 on the bottom and +20 on top, so third-party plugin items rank lowest at 20 or below.
- **`ModeView` has no colour.** Every mode label uses a bold `mode_*` theme style.
- **Notice levels accept Neovim's `vim.log.levels`** as well as names. Headless output prefixes warnings and errors with their level.
- **The double-Esc hint may linger** for up to `flash_duration` (1.5 s) after the cancel.
- **`tools::task::failed_task_creation_returns_retained_quota` is flaky on `mistress` as well,** failing 2 of 20 runs. It is unrelated to this work.
- **Both bar edges are flush (operator, after trying the UI).** The old status bar put one space before the first left item and none after the last right item. That asymmetry is gone: neither edge is padded. The 58- and 40-column fixture strings lose their leading space, and at 58 columns the model keeps one more column (`..t-model`).
