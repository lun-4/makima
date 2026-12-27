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
- `just plain` - lints and tests of makima without ukai. Needs no node, wasm tools or browser
- `just test-ukai` - the tests of the whole of ukai (`ukai-tests`), with the page and the makima that they need

Read `justfile` for more.

Dev builds skip debug info for deps and vendored C (our crates keep it); to debug into a dep set `[profile.dev.package.<name>] debug = true`.

## Nix

`nix develop` (dev shell), `nix build`, `nix fmt` (nixfmt), `nix flake check` (includes git-dep-hashes drift).

## Architecture

Rust workspace, key crates in root dir.

ukai is a codebase beside makima: `ukai-*`, `cordis-*` and `luau-check`. No crate of makima names one of ukai in its manifest, not even for tests. Where makima asks about sessions that somebody else runs, it asks the traits in `makima-lua/src/elsewhere.rs`, which know no daemon, and `ukai-cli` implements them. The binary puts the two together in `src/ukai.rs`, behind its Cargo feature `ukai` (on by default); `src/without_ukai.rs` takes its place without it. The feature leaves whole modules out, and only the files that `src/architecture_tests.rs` lists may ask for it. `scripts/plain-tree.sh` checks that nothing of ukai is in a plain makima.


- makima-ui: Ratatui client (elm like architecture) that renders the journal's session projection and calls agent-layer operations; it writes no session state and holds no Lua VM. All its sessions run in its own process, on one session host with one set of plugins and MCP servers. The UI reaches that host only over the worker protocol, through memory: `src/workers.rs` has its end, and `src/cmd/host.rs`, the only module that names the host types (`src/architecture_tests.rs`), starts and ends the host. `/reload` starts a new one beside the old one. A tab on a session that runs elsewhere has a connection of its own. Headless modes and ACP run their session in process, without the protocol. `/rc` is `event_loop/handoff.rs`: it asks whoever takes sessions (`TakesSessions`), waits until nothing runs, closes the session here and has it opened there. Once it is closed its lease decides whose it is. `makima-ui/src/click.rs` holds the per-frame hit registry: components record `HitTarget`s while they render, `App::view` appends them in render order, and `app/mouse.rs` arbitrates clicks, scrollbar drags, hover, and the modal outside-click gate. `app/phase.rs` has what a tab does with its session (live, rewinding, being replaced, ended, without a worker), and whether it takes input follows from that alone. `app/composer.rs` has what the user typed and has not sent: only `show_typed` puts something in its place, and only `keep_draft` writes it to the session, never before the session is shown; what tabs know of a worker they share is in `WorkerState`. The top and bottom bars are plugin `makima.ui.bar` items laid out by `components/bar.rs`; Rust draws no bar labels of its own (`src/architecture_tests.rs` enforces it). Its modules are public for ukai-tui, which draws a thread with the components of a session
- makima-providers: Provider-neutral types (messages, events, `ModelInfo`, `ThinkingConfig`, errors), the `Provider` trait, `ProviderRegistry`, `ModelTiers` and the login contract (`login.rs`: `AuthSpec`, `AuthStatus`, `InteractionService`). It knows no provider by name, and depends on no makima crate but makima-domain
- makima-domain: Value types with no I/O shared by every crate: ids (`id.rs`), conversation links, usage and cost, `ModelPolicy`, retry and timeout tuning (`Timeouts`)
- makima-agent: Owns the session pipeline and journal, the shared agent backend, persistent actors, and the durable agent graph. Also the login driver (`login.rs`: `drive_login`, `auth_status`, `logout`) and the saved model tiers (`model_tiers.rs`)
- makima-client: what a client does with one open session, without any I/O: following the journal, live text, calls, asks, dialogs, sending, the queue, drafts, setup, what plugins show. A `Session` (`src/session.rs`) begins where a worker answers. It gets each line of the worker, and says in an `Out` what its holder has to do: lines to write, notices, answers. It knows no stream, list or machine: `ukai-core` brings those. Every state machine has a file of its own, and says at its top how it works. `src/wire.rs` has small types for the worker protocol, each with a test against the type of `makima-protocol`. Clocks, threads, async, hash maps and I/O stay out (`tests/architecture.rs`), and so does everything about ukai
- makima-interpreter: code_execution tool implementation using pydantic/monty (a minimal python sandbox)
- makima-json: the JSON reader of the client core for what comes over the wire: `record!` and `tagged!` declare what is read. A crate of its own so that the page of ukai can build it for speed and the rest for size. What the core writes, and what goes between core and shell, stays with serde
- makima-storage: Persistent state across runs. Sessions and machine state (settings, recent models, input history, trusted folders, plugin state) live in SQLite `<state>/makima.db` behind the object-safe `Store` trait (`store/`; `SqliteStore` in `store/sqlite/`; `store/methods.rs` lists its calls for the stores that only pass them on). Sessions are an append-only `records` table (one row per JSONL-shaped record, idempotent appends fenced by a lease); session leases and heartbeats live in the DB (`session_lock` wraps them). `store/import.rs` and `store/import_state.rs` import legacy JSONL logs and state files once and archive them under `sessions/archive/`. `auth/`, `plans/` and per-session offload dirs (`sessions/offload/<id>/`, written through `makima-agent`'s `tools::offload` store) stay files
- makima-store-remote: JSON-RPC 2.0 over WebSocket store server and client (`RemoteStore: Store`), plus `storage-server.json` discovery. `makima storage serve` runs the server on the host; makimas in VMs whose state dir is a shared mount use the client
- makima-config: User config
- makima-lua: Lua plugin system (API mirrored from neovim for plugin compatibility); it receives the built-in plugins as a `Bundle` from the binary that constructs `PluginHost`. `makima.state` registers versioned agent- or session-scoped JSON slots backed by the session journal; plugin VM objects remain transient. Provider host: `makima.api.register_provider` (`api/provider.rs`), `LuaProvider` (`provider.rs`), `ctx.credentials` (`credentials.rs`), the login `ui` (`login_ui.rs`) and streaming `makima.net.send` (`api/net/send.rs`). Frontend widgets are data the TUI renders: `makima.ui.toast` (`api/ui/toast.rs`), `makima.ui.bar` items (`api/ui/bar.rs`), and the agent and session views the TUI publishes back (`api/ui/view.rs`)
- makima-plugins: embeds ./plugins (minus `tests/` dirs and READMEs) as `PLUGINS`. `/rc` (`plugins/rc`) is in it only with its feature `ukai`. Only the binaries (`makima`, `makima-docgen`) depend on it, and other crates only as a dev-dependency, so a plugin edit recompiles just this crate and the binaries; `src/architecture_tests.rs` keeps makima-lua off it
- makima-match: shared fuzzy matching (nucleo): `fuzzy_match`/`fuzzy_resolve` used by command-argument resolution and the `makima.match` Lua API
- makima-acp: ACP ndjson stdio server
- makima-cli: what the commands of makima and of ukai share: logging, printing, serving `makima.db`, stopping on a signal
- makima-docgen: writes the generated docs, and is the library that `ukai-docgen` does the same with
- makima-protocol: serde types of the worker protocol (`_makima/*`), between a frontend and the process that runs its agents. `makima-lua/src/wire*` speaks it over a loopback socket to a worker of the daemon, and through memory in the TUI's own process (`Frontend::inside`). `Loopback`, whose client can also look into the host, is for tests only. The table in `makima-protocol/src/method.rs` says of every method what it carries, what answers it, who takes it and whether only the user causes it; routing and the TypeScript of the web client come from there
- luau-host: creates sandboxed Luau VMs with a memory limit and a watchdog, for makima-lua and ukai-lua
- luau-check: Luau's strict type checker, linked against mlua's Luau (see its README before bumping mlua)
- cordis-graph, cordis-runtime: the plugin lifecycle of ukai, with no Lua and no I/O. The runtime hands out steps and the host reports back. After a change to the graph, run its model test with many seeds
- ukai-lua: runs typed Luau plugins on cordis-runtime (`luau/plugin.luau` is what plugins import, `luau/schema.luau` describes their settings). Every run of a handler or task gets a `Call` (task, cancellation, authority) as its last argument, and a native method gets the same as `Caller`: there is no global current task. It knows grants, registries and native services, and no contract by name
- ukai-plugins: ukai's contracts (`src/contracts.rs` is their only source: `just gen-contracts` writes `luau/contracts/`, and ukai-docgen the reference page; `contract!` also makes the trait that the daemon implements in `ukai-daemon/src/plugins/backing.rs`), the bundled entries in `luau/entries/`, the default composition and what `ukai.luau` changes, and the type check behind `makima ukai check`. Policy goes into a bundled entry; Rust keeps the checks that hold whatever plugin runs
- ukai-directory: the signed, mergeable record of nodes, projects and revocations. What is signed has a constant prefix. A phone (`client_only`) is trusted, and nothing counts that it writes: `Ways` in `revocation.rs` says who is one. `tests/model.rs` has all rules in words and a second time in code; run it with many seeds after a change (`UKAI_MODEL_SEEDS=5000..90000`). `renewal.rs` carries projects over from a directory that was signed without the prefix
- ukai-store: `ukai.db`, what a daemon keeps apart from the sessions: its directory, which sessions are threads, which folders ukai made itself and may delete. Besides makima-storage the only crate that may use rusqlite
- ukai-net: links and raw byte streams between nodes over iroh. tokio stays in here; the rest of ukai sees flume channels and blocking readers and writers
- ukai-transfer: copies a project folder over any `Read`/`Write`: the file set git would keep, tar and zstd, a commit marker, and an incoming folder that moves into place last. No network or daemon types
- ukai-client: what every ukai client shares: ukai's own directories (`dirs.rs`), finding the daemon, requests and events. A request is sent as its type in `ukai_protocol::ask`, which knows its answer. A failure that a client acts on is a `Failure`, never a code compared by hand. Protocol logic that the TUI and the CLI share belongs here. What a client does for its user belongs into ukai-core
- ukai-core: what every client of ukai does, as one state machine without any I/O. An open thread is a `Session` of makima-client whose worker is behind the daemon (`thread/mod.rs`); enrolment, links, lists, starting and revocation are here. The Android app and the TUI link it through `ukai-core-host`, and the page runs it as `ukai-core.wasm` (`ukai-core-wasm/`). [docs/ukai-core.md](./docs/ukai-core.md) says how it works and where a change goes, `.agents/makima-plans/120-ukai-core-behaviour.md` has every rule with its id. `Core::handle(now, Input) -> Vec<Effect>` is all of it, and `src/lib.rs` says what a shell has to keep to. Time, random bytes and what was stored come in from outside, so a session can be replayed (`replay.rs`, feature `test-support`); `tests/architecture.rs` keeps clocks, threads, async, hash maps and I/O out. Each part (`part.rs`) is a state machine that never calls another one: what several need is in `Known`. Whatever asks the user step by step (going back, a plan, a login) is one `Dialog` (`makima-client/src/dialogs.rs`), which every client draws with one component, and what only some screens can do goes through `Screen::own_menus`. A rule of a client is fixed here or in makima-client, with a scenario in `scenarios/`, and never in a shell, which only carries out effects
- ukai-core-wasm: builds `ukai-core` into the `ukai-core.wasm` of the page (a workspace of its own like `ukai-web/net/`, `just web-core`): plain exports, JSON in and out, the bytes of writes after it, no imports. The scenarios play against it in node, through the page's `core.ts` (`ukai-web/tests/scenarios/`). It goes into `ukai-web/dist/` like the rest of the page, and `ukai-web/built.rs` checks for whoever embeds it that it is what the sources give
- ukai-core-host: runs `ukai-core` for the clients written in Rust (the phone and the TUI) and re-exports its types. A panic ends only the core, and nothing prints it; the client begins again from what was saved. So a client depends on this crate, never on `ukai-core`, and `panic = "abort"` must not be set (tests check both)
- ukai-protocol: the `requests!` table has each request once, with its answer and what it does (`Mark`: slow, changes the directory)
- ukai-daemon: `makima ukai daemon`, which serves `makima.db` to its workers and answers ukai clients on loopback. Its own state is `ukai.db` (ukai-store). `threads.rs` runs one `makima worker` per thread, which only the daemon starts and which refuses one of another version before it opens the store, checks its launch spec (`launch.rs`), connects as its owner (`worker.rs`), continues what an earlier daemon left, and stops idle workers. An owned worker uses only the daemon's store, never reconnects to it, and leaves with the daemon. `/rc` asks `Threads::may_take` first and then `Threads::take`, which records the thread, starts a worker like any other and answers once the session is open. The environment and the flags for one run that come along are for that first worker only, stay in memory and are never logged. `plugins/` hosts the plugins: `driver.rs` owns the VM on a thread of its own, `backing.rs` carries the contracts out, and everything else asks through the `Plugins` handle, always with a limit. Across machines: `asks.rs` has what nodes ask each other, one stream each, in JSON that stays as it is; `fleet.rs` keeps the threads of all machines, and `Fleet::ask` has a machine do an `Errand`: `Fleet::perform` does it here, whoever asked, or it goes to that node; `starting.rs` starts a thread here, copy first; `channel.rs` carries `_ukai/thread/open`, a raw byte channel to a worker with one TCP connection and one iroh stream of its own, so that a slow client stalls only itself. Worker tokens never leave their machine. Revoking a node uses `Streams::cut`, because dropping a link flushes first. `web.rs` serves the web client on loopback: own `Host` and `Origin` only, and a WebSocket that carries the bytes of a local client's socket. A phone is a node that only asks (`client_only`); it opens a stream with `Ask::Client`, which then works like a local client's connection
- ukai-tui: the screens of `makima ukai` around a thread (threads, new thread, projects, machines, plugins). They draw the views of `ukai-core` (`world.rs`), and `shell.rs` runs it through `ukai-core-host` and carries out its effects. A thread on screen (`thread.rs`, `talk.rs`, `surfaces.rs`, `dialog.rs`) is the core's too, drawn with the components of makima-ui, and `makima_lua::as_json` reads what the core passes on as the worker said it. Its slots are files in `<ukai's state>/tui/`
- ukai-cli: all commands of `makima ukai` (`args.rs`, `commands.rs`), the daemon's command (`daemon.rs`), files that are still in the places of earlier builds (`old_places.rs`), and what makima is told of sessions of the daemon (`elsewhere.rs`)
- ukai-docgen: writes the reference of the contracts, and the types that the page takes from Rust
- ukai-tests: tests of the whole of ukai, with real daemons, workers, terminals, a browser and the phone's shell. They run the makima that is built, or the one that `MAKIMA_TEST_PROGRAM` names
- ukai-web: the web client. `app/` is its source (TypeScript, React, esbuild), `net/` is iroh in wasm for phones (a workspace of its own), and `just web-all` builds both and `ukai-core.wasm` into `dist/`, which git ignores and the next `cargo build` embeds. It builds only what changed, and `just test` and `just ci` run it first. `cargo build` alone needs neither node nor wasm tools: `build.rs` embeds what is in `dist/`, warns when it is incomplete or outdated, and a makima without the page says so in the daemon and the CLI. `UKAI_WEB_DIST` names another folder (an absolute path) and makes a warning an error; releases and nix set it. `app/src/generated/` comes from the Rust types through ukai-docgen (`just gen-docs`): both protocols with what each method carries, what goes between `ukai-core.wasm` and the page, the records of a journal, and the look. So change the Rust types, then run `just gen-docs` and `just web`. The page is a shell of `ukai-core`: `app/src/core.ts` runs the wasm, `shell.ts` carries out effects (`ask` ties each method of the daemon to its types), `store.ts` holds the views that React reads, and `surfaces.ts` gives raw JSON its types; a cast anywhere else hides a wrong field. Nothing from a thread may become HTML: the page has a strict content policy with Trusted Types. `ukai-tests/tests/daemon_workers/web.rs` drives a real browser: install Chromium or Chrome, or name one in `MAKIMA_TEST_BROWSER`
- ukai-phone: the shell of the Android app (`android/`), an experiment. It has no rule of its own: `src/shell.rs` is one thread that gives the core what happens (through `ukai-core-host`) and carries out its effects, `src/net.rs` has the tasks for links and streams, and `src/api.rs` repeats the core's views and actions for UniFFI, which the compiler checks. A core that ends is begun anew from what was saved. It carries nothing of a machine (`src/architecture_tests.rs`). `ukai-tests/tests/daemon_workers/phone.rs` runs it against real daemons

Tool calls: every call, from the model or from another tool, is a `CallScope` (`makima-agent/src/calls/`) with an id, an origin, one end and a saved record. See [Tool calls](docs/agent-system.md#tool-calls). Three rules keep it that way (`src/architecture_tests.rs` checks what it can):

- The scope holds the state, and events announce changes to it. Whatever a frontend can draw is readable from the scope while the call runs, and from the journal once it ended. Send an event about a call only from `CallFeed`.
- The kernel stores facts, not appearance. Whether calls are open, indented or folded belongs to each frontend.
- A tool declares what the host needs to know, and the host never refers to it by name. A user plugin can do everything `batch` does.

Centered windows: `WindowSize` (`makima-lua/src/api/util/window.rs`) is the only place that decides their size. A new window names what it is, a list or a dialog, through `Modal` in Rust or `kind` on `makima.ui.open_win` in Lua, and does no arithmetic of its own. A new list window also goes into `ListWindow` in `makima-ui/src/event_loop/tests/windows.rs`.

Invariant: no `Drop` reachable from Lua touches the VM. Luau can free a coroutine, userdata, or closure capture inside a GC sweep, where any `Lua` call aborts the process: a silent SIGSEGV on macOS. Such types hold no `Lua`; they park work in a Lua-free queue (`JobStore`'s released receivers, `DepthGuard`'s `Arc<Mutex>`) and the next safe point applies it. Run Lua callbacks through `Function::call_async`, never `Thread::into_async` (clippy enforces it): an abandoned coroutine future would otherwise be dropped by the collector.

Invariant: only makima-storage and ukai-store touch `rusqlite` (architecture test), and `makima.db` is never opened on a shared mount; remote access goes through `Store`. Everybody reaches the store through `StateDir::store()`; only what sets it up names `SqliteStore` or `RemoteStore` (architecture test). Every `Store` call may block on disk or network: never call it on an async executor or the UI thread (use `smol::unblock` or a dedicated thread).

Built-in lua plugins in ./plugins: index (return a compact skeleton of a source file using tree-sitter), bash, glob, question, skill, memory, webfetch, websearch, todo_write, read, write, edit, task, code_execution (python sandbox), batch, splash (the home-screen renderer; it owns the version UI via `makima.version()`), toasts (turns every `makima.notify` notice, the host's included, into a toast), history (the `/history` list of sent prompts and its keys, on `makima.input_history`), bars (fills the top and bottom bars from the agent and session views), btw (`/btw`, a question beside the conversation, answered by a temporary fork in a window, or in text where no windows are), providers (every built-in provider, the models.dev catalog providers, and custom providers from `providers.toml`).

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

Generated by `makima-docgen` (`just gen-docs` / `just gen-docs-check`): tools, providers, configuration, lua-api, plugins, keybindings, commands. `ukai-docgen`, by the same recipes: ukai-contracts. Bundled Lua command docs use static extraction of direct `makima.api.register_command` calls with one inline table and literal metadata fields. Keep that contract within the Lua grammar supported by `tree-sitter-lua`; unsupported expressions and Luau-only syntax fail generation instead of being omitted.

Hand-written: quick-start, permissions, skills, mcp, cli, headless, acp, token-economy, context, and the docs index.

Docs follow [Diátaxis](https://diataxis.fr/) (guides for goals, reference for lookup, concepts for understanding); keep one canonical home per topic, link instead of duplicating.

Tone: warm, simple, concise, easy for non-native English, story telling. No em-dashes, no emojis, no AI tone. Audience is competent devs: no hand-holding, no fluff, every line earns its place. ASCII diagrams (in ``` blocks) where they beat prose.
