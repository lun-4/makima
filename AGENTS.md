makima is an extensible AI coding agent harness built on a tight, durable Rust core and a programmable Luau guest layer. See [VISION.md](./VISION.md) for the architectural north star and design principles.

## Code guidelines

- No trivial comments
- Minimal bloat (KISS, DRY, SRP)
- No unnecessary state (variables, fields, arguments)
- Each line of code should justify its existence
- Follow Rust idioms and best practices
- Latest Rust features can be used
- Descriptive variable and function names
- No wildcard imports
- Import types at top of file and use short names everywhere (e.g. `use std::sync::Arc;` then `Arc<T>`, never `std::sync::Arc<T>` inline)
- Keep consts at top of file, right after imports
- Explicit error handling with `Result<T, E>` over panics
- Use `color_eyre` when the specific error is not as important
- Use custom error types using `thiserror` for domain-specific errors
- Place unit tests in the same file using `#[cfg(test)]` modules
- Add dependencies to global `Cargo.toml`, and then set workspace=true in specific package
- Try solving with existing dependencies before adding new ones
- Prefer well-maintained crates from crates.io
- Be mindful of allocations in hot paths
- Prefer structured logging (wide logs with a bunch of useful fields)
- Provide helpful error messages
- Use #[test_case] when writing tests, and use snake_case for naming the tests
- No need for bullshit tests (e.g. tautology)
- Make sure tests are not flaky (no weird sleeps)
- No inline magic numbers or strings
- In tests const error/status messages and assert against the shared constant
- Add #[derive(Copy)] only on structs with 1 primitive field
- NO TRIVIAL COMMENTS

## Testing

Cheapest first, and scope to the crate you touched while iterating:

- `just check` (or `cargo check -p <crate> --tests`)
- `just lint` - `cargo clippy --all --tests -- -D warnings`
- `just test` - `cargo nextest run --workspace`

Read `justfile` for more.

Dev builds skip debug info for deps and vendored C (our crates keep it); to debug into a dep set `[profile.dev.package.<name>] debug = true`.

## Nix

`nix develop` (dev shell), `nix build`, `nix fmt` (nixfmt), `nix flake check` (includes git-dep-hashes drift).

## Architecture

Rust workspace, key crates in root dir:

- makima-ui: Ratatui client (elm like architecture) that renders the journal's session projection and calls agent-layer operations; it writes no session state. `makima-ui/src/click.rs` holds the per-frame hit registry: components record `HitTarget`s while they render, `App::view` appends them in render order, and `app/mouse.rs` arbitrates clicks, scrollbar drags, hover, and the modal outside-click gate. The top and bottom bars are plugin `makima.ui.bar` items laid out by `components/bar.rs`; Rust draws no bar labels of its own (`src/architecture_tests.rs` enforces it).
- makima-providers: Provider-neutral types (messages, events, `ModelInfo`, `ThinkingConfig`, errors), the `Provider` trait, `ProviderRegistry`, `ModelTiers` and the login contract (`login.rs`: `AuthSpec`, `AuthStatus`, `InteractionService`). It knows no provider by name, and depends on no makima crate but makima-domain
- makima-domain: Value types with no I/O shared by every crate: ids (`id.rs`), conversation links, usage and cost, `ModelPolicy`, retry and timeout tuning (`Timeouts`)
- makima-agent: Owns the session pipeline and journal, the shared agent backend, persistent actors, and the durable agent graph. Also the login driver (`login.rs`: `drive_login`, `auth_status`, `logout`) and the saved model tiers (`model_tiers.rs`)
- makima-interpreter: code_execution tool implementation using pydantic/monty (a minimal python sandbox)
- makima-storage: Persistent state across runs. Sessions and machine state (settings, recent models, input history, trusted folders, plugin state) live in SQLite `<state>/makima.db` behind the object-safe `Store` trait (`store/`; `SqliteStore` in `store/sqlite/`). Sessions are an append-only `records` table (one row per JSONL-shaped record, idempotent appends fenced by a lease); session leases and heartbeats live in the DB (`session_lock` wraps them). `store/import.rs` and `store/import_state.rs` import legacy JSONL logs and state files once and archive them under `sessions/archive/`. `auth/`, `plans/` and per-session offload dirs (`sessions/offload/<id>/`, written through `makima-agent`'s `tools::offload` store) stay files
- makima-store-remote: JSON-RPC 2.0 over WebSocket store server and client (`RemoteStore: Store`), plus `storage-server.json` discovery. `makima storage serve` runs the server on the host; makimas in VMs whose state dir is a shared mount use the client
- makima-config: User config
- makima-lua: Lua plugin system (API mirrored from neovim for plugin compatibility); it receives the built-in plugins as a `Bundle` from the binary that constructs `PluginHost`. `makima.state` registers versioned agent- or session-scoped JSON slots backed by the session journal; plugin VM objects remain transient. Provider host: `makima.api.register_provider` (`api/provider.rs`), `LuaProvider` (`provider.rs`), `ctx.credentials` (`credentials.rs`), the login `ui` (`login_ui.rs`) and streaming `makima.net.send` (`api/net/send.rs`). Frontend widgets are data the TUI renders: `makima.ui.toast` (`api/ui/toast.rs`), `makima.ui.bar` items (`api/ui/bar.rs`), and the agent and session views the TUI publishes back (`api/ui/view.rs`)
- makima-plugins: embeds ./plugins (minus `tests/` dirs and READMEs) as `PLUGINS`. Only the binaries (`makima`, `makima-docgen`) depend on it, and other crates only as a dev-dependency, so a plugin edit recompiles just this crate and the binaries; `src/architecture_tests.rs` keeps makima-lua off it
- makima-match: shared fuzzy matching (nucleo): `fuzzy_match`/`fuzzy_resolve` used by command-argument resolution and the `makima.match` Lua API
- makima-acp: ACP ndjson stdio server

Tool calls: every call, from the model or from another tool, is a `CallScope` (`makima-agent/src/calls/`) with an id, an origin, one end and a saved record. See [Tool calls](docs/agent-system.md#tool-calls). Three rules keep it that way (`src/architecture_tests.rs` checks what it can):

- The scope holds the state, and events announce changes to it. Whatever a frontend can draw is readable from the scope while the call runs, and from the journal once it ended. Send an event about a call only from `CallFeed`.
- The kernel stores facts, not appearance. Whether calls are open, indented or folded belongs to each frontend.
- A tool declares what the host needs to know, and the host never refers to it by name. A user plugin can do everything `batch` does.

Centered windows: `WindowSize` (`makima-lua/src/api/util/window.rs`) is the only place that decides their size. A new window names what it is, a list or a dialog, through `Modal` in Rust or `kind` on `makima.ui.open_win` in Lua, and does no arithmetic of its own. A new list window also goes into `ListWindow` in `makima-ui/src/event_loop/tests/windows.rs`.

Invariant: no `Drop` reachable from Lua touches the VM. Luau can free a coroutine, userdata, or closure capture inside a GC sweep, where any `Lua` call aborts the process: a silent SIGSEGV on macOS. Such types hold no `Lua`; they park work in a Lua-free queue (`JobStore`'s released receivers, `DepthGuard`'s `Arc<Mutex>`) and the next safe point applies it. Run Lua callbacks through `Function::call_async`, never `Thread::into_async` (clippy enforces it): an abandoned coroutine future would otherwise be dropped by the collector.

Invariant: only makima-storage touches `rusqlite` (architecture test), and `makima.db` is never opened on a shared mount; remote access goes through `Store`. Every `Store` call may block on disk or network: never call it on an async executor or the UI thread (use `smol::unblock` or a dedicated thread).

Built-in lua plugins in ./plugins: index (return a compact skeleton of a source file using tree-sitter), bash, glob, question, skill, memory, webfetch, websearch, todo_write, read, write, edit, task, code_execution (python sandbox), batch, splash (the home-screen renderer; it owns the version UI via `makima.version()`), toasts (turns every `makima.notify` notice, the host's included, into a toast), history (the `/history` list of sent prompts and its keys, on `makima.input_history`), bars (fills the top and bottom bars from the agent and session views), providers (every built-in provider, the models.dev catalog providers, and custom providers from `providers.toml`).

## Providers

Every provider lives in Lua. Rust never names a provider id or endpoint; `src/architecture_tests.rs` enforces this. `plugins/providers/init.lua` registers them all. Modules under `plugins/providers/providers/` hold the providers and what they share: codecs (`chat_completions`, `responses`, `anthropic`, `gemini`, `sse`, `bedrock_eventstream`), `http` (API keys and rotation, `${VAR}` headers, error responses, `config_error`), `openai_compat` (the factory for Chat Completions providers), `local_server`, `thinking`, `catalog` and `sigv4`. `types.lua` holds Luau annotations for authors.

Every model list comes from `ProviderRegistry::listed_models`, which leaves out providers whose last auth check was `missing` or `failed`, or has not landed yet. A subagent's tier is resolved by `search_tier`: the model the user assigned to the tier unless its provider is `missing`, then the agent's own provider, then only listed providers. It waits for a running check. It reports whatever a slow or failed check made it pass over, and the user gets that as a notice. The registry runs the checks itself. Frontends read the list through `ModelCatalog::listed` or `ToolContext::listed_models` and keep no copy, except the picker's projection for the agent it was opened on (`src/architecture_tests.rs` enforces this).

Adding a provider:

- An OpenAI-compatible API is a `def` table in `plugins/providers/providers/<id>.lua`, added to the `openai_compat` list in `init.lua`. Read the `def` fields at the top of `openai_compat.lua`.
- Anything else returns a `register_provider` spec from its module. The fields (`id`, `display_name`, `models`, `prepare`, `discover`, `config`, `auth`, `aliases`, `section`, `auth_status`, `logout`, `docs`) and the instance and error contract are documented on `register_provider` in `makima-lua/src/api/provider.rs`. Reuse a codec and `http` rather than parsing streams or reading keys yourself.
- Name how the API takes thinking once, as a dialect from `thinking.lua` (`def.thinking`), so what `/thinking` shows and what requests carry come from the same place. A spec that is not a `def` puts `thinking.levels(dialect, max)` in the descriptor's `thinking_levels` and encodes with the same dialect. `plugins/providers/tests/thinking_levels.lua` compares the two for every curated model.
- Send requests with `ctx.send` (the plugin's `makima.net.send`, which has no private-address guard, so never give it a URL the model chose), store secrets with `ctx.credentials`, and return `http.config_error(message)` for what only the user can fix (missing key, setting or login), so the host does not retry it.
- The host retries an error only when it names `retry`. `init.lua` passes every provider it registers through `http.classify_stream`, which names the class from the status or the `makima.net.send` failure; a provider that knows better (a step that must not repeat) names `retry` itself.
- Return an `auth_status` that matches what `prepare` accepts: a provider that reports `missing` while it works has its models hidden.
- Fill `docs` (`env`, `endpoint`, `notes` in Markdown): docgen renders the providers page from the registry, and a provider without `docs` is left off it. Run `just gen-docs`.
- Write a spec in `plugins/providers/tests/<id>.lua` with `makima.test_helpers` (`t.provider_ctx` scripts responses and credentials); `makima-lua/tests/specs.rs` runs every `plugins/*/tests/*.lua`. Test what is specific to the provider, not the shared codecs again.

## Docs

Homepage: ./site/. User docs: ./site/docs/.

Generated by `makima-docgen` (`just gen-docs` / `just gen-docs-check`): tools, providers, configuration, lua-api, plugins, keybindings, commands. Bundled Lua command docs use static extraction of direct `makima.api.register_command` calls with one inline table and literal metadata fields. Keep that contract within the Lua grammar supported by `tree-sitter-lua`; unsupported expressions and Luau-only syntax fail generation instead of being omitted.

Hand-written: quick-start, permissions, skills, mcp, cli, headless, acp, token-economy, context, and the docs index.

Docs follow [Diátaxis](https://diataxis.fr/) (guides for goals, reference for lookup, concepts for understanding); keep one canonical home per topic, link instead of duplicating.

Tone: warm, simple, concise, easy for non-native English, story telling. No em-dashes, no emojis, no AI tone. Audience is competent devs: no hand-holding, no fluff, every line earns its place. ASCII diagrams (in ``` blocks) where they beat prose.
