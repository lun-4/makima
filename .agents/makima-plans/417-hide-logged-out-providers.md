# Hide logged-out providers from every model list (#417)

## Goal

No model list shows a provider whose auth is `missing` or `failed`: not `/model`, the picker, `@model:`, `Agent:available_models`, the ACP and SDK model options, nor `makima models`. All of them read one function on `ProviderRegistry`, so they cannot diverge. A subagent that asks for a tier is never sent to another provider that is logged out either.

## Implementation Summary

Operator decision: "same rule everywhere, including with ACP. All of these should be strongly unified so they can't diverge at all."

Today there are several copies of the list. `ModelCatalog.models` is a grow-only union held in an `ArcSwapOption` and handed to the orchestration, `ModelArgSource` and each `App`. Headless `/model` reads `ProviderRegistry::offline_ids` instead. `makima models` prints raw `fetch_all` batches. None consults auth.

The new shape:

- **One source.** `ProviderRegistry::listed_models(&policy)` is computed on read from each entry's descriptors and its last auth check. It is the only bulk source of `ModelId`s. The shared cell, `offline_ids` and the ids in `ModelBatch` are deleted.
- **One checker.** The registry runs the auth checks itself. `fetch_all` always checks alongside discovery, so nothing can discover without checking. `makima auth status`, the login picker and startup auto-detect use the same checker.
- **One check in flight per provider.** Callers join a running check instead of starting another. A deadline bounds how long a caller waits and never cancels the check.
- **One rule.** `AuthState::is_usable()` replaces the two copies of `Missing | Failed` (`src/setup.rs:72`, `makima-agent/src/login.rs:218`).
- **Unchecked means unlisted.** A provider appears only after a check says it is usable. Forgetting to check then gives an empty list, not a silent return of this bug.

Crates: `makima-providers`, `makima-agent`, `makima-lua`, `makima-ui`, `makima-acp`, root `src/`, `plugins/providers`, `makima-docgen`, `site/docs`.

Non-goals:

- Redesigning tiers (#89, #352). Only which providers a tier fallback may pick changes here.
- Persisting discovery across runs (#459) and cold ACP answers (#460).
- Rejecting an explicit `provider/id`. Typing one stays allowed, as documented.

## Implementation Plan

### Phase 1: make `auth_status` accurate (Lua)

Two bundled providers report `missing` while they work. Filtering without this fix would hide usable models.

1. `plugins/providers/providers/local_server.lua:98`: `auth_status` looks only at `config.base_url`, but `host()` also reads `def.host_env`. When the key status is `missing`: return `configured` if `config.base_url` is set, else `{ state = "env", detail = "via " .. def.host_env }` if the variable is set and not empty. This covers `OLLAMA_HOST` and `LLAMA_CPP_HOST`.
2. `plugins/providers/providers/opencode.lua:135`: when the status is `missing` and `M.free_models(config, member)` is true, return `{ state = "configured", detail = "free models" }`. Go reads the flag from Zen's section, which `M.free_models` already handles.
3. `plugins/providers/providers/claude_agent.lua:264`: correct the `discover` comment. Cached models still describe a model, but are listed only once logged in.

### Phase 2: the registry owns the check and the list (`makima-providers`)

1. `login.rs`: add `AuthState::is_usable(self) -> bool`, false for `Missing` and `Failed`.
2. `registry.rs`, `ProviderBackend::auth_status` becomes `fn auth_status(&self, config: Option<Value>) -> BoxFuture<'static, Result<AuthStatus, AgentError>>`. `None` means the saved `providers.toml` section, as `discover` reads it. The login driver passes `Some(pending)`. The backend now owns the credentials-file fallback, so the registry needs no `StateDir` and keeps its dependency on `makima-domain` only.
3. `Entry` gains:
   - `auth_check: Arc<Mutex<AuthCheck>>`, holding `usable` (false until a check lands), `generation`, and `pending: Option<Shared<smol::Task<AuthStatus>>>` (`futures::future::Shared`). `Entry::check()` returns a clone of the pending check, or spawns one when there is none or `peek()` says the last one finished. Spawning matters: an unpolled `Shared` stalls, and a later caller would then join an answer from long before. The task records `usable` itself, once, as it completes, and holds only a `Weak` to the mutex. Never poll or await while holding the mutex.
   - A check that takes longer than `AUTH_CHECK_TIMEOUT` (60 s, above Claude Code's own 30 s limit) becomes `Failed`, so one that never returns is not joined forever. Make the duration a registry field so a test can shorten it. An `Err` is logged and becomes `Failed` with its text as detail (move this from `makima-agent/src/login.rs:301`).
   - `Entry::accept(status)` records a status the login driver has just verified and drops the pending check from the slot. A superseded check must not record: keep `usable`, the pending check and a generation under one mutex, and let a check record only while its generation is current.
   - `backend` becomes private, with `login`, `logout` and `auth_status(config)` methods for the login driver. Nothing outside the crate can then call `discover` directly.
4. Add `ProviderRegistry::check_auth(&self)`, which returns a future of `Vec<(Arc<str>, AuthStatus)>` in registration order. It joins or starts `Entry::check()` for every entry, and takes a callback that runs as each lands, so a finished check is published without waiting for a slow one. Add `pending_checks(&self)`, a future over the checks already running that starts none, or `None` when there are none. The entry's slot keeps a check alive, so dropping a round loses nothing. `fetch_all` does the same.
5. Replace `offline_ids` with `listed_models(&self, policy: &ModelPolicy) -> Vec<ModelId>`: entries that are usable, in registration order, filtered by policy.
   - Add `fallback_for_tier(&self, tier, policy) -> Option<ModelId>` beside it, over the same usable entries: the user's override for the tier if its provider is usable and the policy allows it, else the first usable provider with an `allowed_id_for_tier`. It replaces `id_for_tier_any`, which is deleted so no unfiltered cross-provider lookup is left. Move its assertion in `providers_keep_registration_order` (`registry.rs:564`) to the new function.
   - Add `allowed_id_for_tier(provider, tier, policy) -> Option<ModelId>`: the user's override if it names this provider and the policy allows it, else the first allowed descriptor of the tier that no override gave to another tier. `model_for_tier` cannot serve here: its last step ignores such assignments, so a "weak" model the user made strong could be picked and escalate past the parent.
   - `id_for_tier`, `allowed_id_for_tier` and `model_for_tier` stay ungated. They name one provider: the agent's own, one that just logged in, or the one docgen is rendering.
6. `fetch_all(&self, refresh: bool, on_ready)` drops its policy argument. For every entry it queues the auth check and, if there is one, the discovery, as separate futures in one `FuturesUnordered`, so a slow listing never delays hiding and a slow check never delays metadata.
7. `ModelBatch` (`provider.rs:107`) becomes `{ provider: Arc<str>, answered: bool, warnings: Vec<String> }`:
   - `answered`: its discovery landed, or its check did and it has no discovery.
   - It carries no ids, so no caller can build a list from it.
   - It does not say whether the list changed. The login picker, reactivation and an SDK runtime being replaced can all change the registry without a batch, so a before/after comparison would miss them.
8. `test_util.rs`: `OfflineBackend` reports `Configured`, and `offline_registry` runs `check_auth` to completion before returning, so tests get a registry whose checks have landed. Add a helper taking an `AuthState` per provider for the new tests.

### Phase 3: Lua backend and login driver

1. `makima-lua/src/provider.rs` `LuaBackend::auth_status`: use the given config or `callbacks.config()`, and call the Lua `auth_status` when there is one. Without one: `Saved` if the credentials file exists; else `Configured` if the provider has no login methods; else `Missing`. Read the file with `smol::unblock(load_credentials)`. Resolve `host_state_dir(lua)` when the check runs, not in `registered()`: its error must become a `Failed` status, not drop the provider from the registry.
   - The "no login methods" case is new. Such a plugin provider has nothing to log in to, and would otherwise be hidden for good.
2. `makima-agent/src/login.rs`: delete `status_of`. `checked_login` calls `entry.auth_status(Some(config))` and tests `is_usable()`; it must not record, because a failed login rolls back. It returns the verified status too, and `drive_login` passes it to `entry.accept(status)` after `rollback.disarm()`, so a check started before the login cannot land later and hide the provider again. `auth_status(registry)` builds `ProviderStatus` from `registry.check_auth()` and drops its `storage` and `providers_file` arguments, as does `provider_options`.
3. Update callers: `src/setup.rs:69` (use `is_usable()`), `src/cmd/subcmd.rs:248`, `src/cmd/mod.rs:185`, and the tests in `login.rs`, `subcmd.rs`, `makima-lua/tests/providers/auth.rs`.
4. Update the other `ProviderBackend` fakes: `makima-lua/src/test_support.rs`, `makima-lua/tests/session/restart.rs`, `src/sdk_mode/tests.rs`, `makima-acp/src/server/tests.rs`, `makima-agent/src/actor/config_tests.rs`, `makima-ui/src/event_loop/tests/discovery.rs`.

### Phase 4: the catalog stops holding a list (`makima-lua/src/orchestration`)

1. `ModelCatalog` becomes `{ providers, policy: Arc<ModelPolicy>, attached, checks: Arc<Mutex<Option<Task<()>>>> }`:
   - `new(providers, policy)` replaces `offline`.
   - `listed()` returns `providers.listed_models(&policy)` and replaces `models()` and `snapshot()`.
   - `check_auth(bound)` starts a round as a task kept in `checks` and waits for it at most `bound`. Past the bound the task goes on: a late check still republishes to attached sessions. The task holds a `Weak` to `checks`, not the catalog that owns it. A new round replaces the task and joins its pending checks. Front ends pass `AUTH_CHECK_BOUND` (500 ms) before opening a session.
   - `discover(active, applied)` uses the stored policy. Fold `discover_from` into it. `wait_active` is released by the active provider's `answered` batch, still after its agents are refreshed: print's first turn relies on that metadata.
   - Both feed one refresh loop. It takes a landing, drains whatever else has landed, and calls `applied` once with the collected warnings **before any await**, so a session busy with another option change cannot hold back the picker. Then it refreshes the agents on providers whose discovery landed (a check changes no metadata) and publishes `listed()` once to each attached session. Draining keeps about 100 models.dev providers from each waking the UI.
   - Publish after every burst, whether or not that burst changed the list, and read `listed()` at that moment. `update_model_values` commits nothing when the definition is unchanged (`makima-agent/src/session/options.rs:644`). It also moves `initial_value` to the current model, so the first publish after a model switch still commits once, which is harmless. It now runs per burst, so replace its nested duplicate scan (`makima-agent/src/session/coordinator.rs:2585`) with a `HashSet`.
   - `apply(provider)` stays as the single-provider entry point the tests use.
2. Add `ToolContext::listed_models(&self)` (`makima-agent/src/tools/mod.rs:539`), which is `self.providers.listed_models(&self.model_policy)`.
3. `OrchestrationServices::available_models`: implement it as the trait's provided method over `self.template(target)?.listed_models()`, and delete the override in `targets.rs:378`. Remove the `models` field and argument from `AgentOrchestration::new` and `bind_root`.
4. `command_host.rs:78` uses `target.template.listed_models()`; `makima-agent/src/command.rs:217` uses `self.providers.listed_models(read.model_policy())`.

### Phase 5: front ends

1. **TUI**
   - `event_loop/commands.rs:431` `target_models` and both branches of `sync_model_discovery` (`orchestration.rs:132`) use the target template's `listed_models()`.
   - `ModelArgSource` takes a `ModelCatalog` instead of the cell. With targets it lists the live target's `template.listed_models()`, without targets `catalog.listed()`.
   - `App.available_models` becomes a `ModelCatalog`; `completion_ctx` (`app/mod.rs:2783`) calls `listed()`.
   - Keep `model_picker_models`. It is the picker's private projection for its chosen target, and `project_model_discovery` stays its only writer.
   - Do not block startup on checks. The startup discovery fills the list, and login and every picker open already send `RefreshModels`, which now re-checks auth.
2. **Print** (`src/print.rs:331`) and **SDK** (`src/sdk_mode/mod.rs:483`): await `catalog.check_auth(AUTH_CHECK_BOUND)` before building `model_options`. Discovery still starts after the root is attached, and joins any check still pending.
   - SDK `set_model` with a bare id (`resolve_set_model`, `src/sdk_mode/mod.rs:1660`) searches the listed models only. On a miss, and only while a check is pending, await `pending_checks()` for at most `ACTIVE_DISCOVERY_BOUND` and look once more before answering `invalid model`. The handler runs on the input loop, so an unknown id must not cost 3 s when there is nothing to wait for. Otherwise a client on `claude-agent` would fail where the cached models resolve today.
3. **ACP** (`makima-acp/src/server.rs`): await `srv.catalog.check_auth(AUTH_CHECK_BOUND)` before each session open, so a long-running server sees a login or logout made since it started, even when that check outlasts the bound. After `bound.activate()`, call `coordinator.update_model_values(srv.catalog.listed())`, because a check can land between the snapshot and the root being attached. Log a failure as a warning.
4. **`makima models`** (`src/cmd/subcmd.rs:314`): run `fetch_all(refresh, ..)`, printing warnings to stderr as they land, and print each provider's part of `listed_models(&policy)` as soon as it has answered and is known to be logged in. The order can differ between runs, and a slow provider holds back only its own models.
5. **Startup placeholder** (`src/cmd/tui.rs:185`): with nothing logged in, the login screen still needs some model. Both of today's lookups there ignore auth on purpose, and one is `id_for_tier_any`. Replace them with `ProviderRegistry::startup_placeholder(&policy) -> Option<Model>`: the strong, else medium, else weak default of any provider in registration order (the user's override first), else the first allowed descriptor. Document that it ignores auth and is not a listing. Move the choice of model, fallback or placeholder out of `build_stack` into a function that takes the registry, so it can be tested without the developer's own logins.
6. `makima-lua/src/api/agent/reactivation.rs:82`: adapt to the new `fetch_all` and batch. It keeps reading `listings()`, so a saved child on a logged-out provider still fails with its real error.

7. **Tier fallback for subagents** (`resolve_model_from_ctx`, `makima-lua/src/api/agent.rs:216`). The order becomes:
   1. No tier, or a tier equal to the parent's after `capped_at`: the parent's model, as today.
   2. `allowed_id_for_tier(slug, effective, policy)` on the agent's own provider. It is not gated: the agent is already running on that provider.
   3. `fallback_for_tier(effective, policy)`, so logged-out providers are skipped. A provider the policy rules out no longer ends the search, as it does today.
   4. The parent's model, with `info!` naming the requested tier and the model used. Operator decision; it cannot escalate, because it is the parent's own model.

   Tier resolution then cannot fail, so return `Model` instead of `Result`. An exact `model` still errors as before and is never substituted.

### Phase 6: guard and docs

1. `src/architecture_tests.rs`: add `model_lists_come_from_the_registry`. It scans `FRONTEND_ROOTS` plus `makima-lua/src` and `makima-agent/src`, where the old copies lived, and rejects outside a named list with reasons:
   - `listings`: only `reactivation.rs`.
   - `fetch_all`: only `catalog.rs`, `reactivation.rs` and `src/cmd/subcmd.rs`.
   - `startup_placeholder`: only `src/cmd/tui.rs`.
   - `ArcSwapOption<Vec<ModelId>>`: only the picker's projection (`app/mod.rs`, `model_picker.rs`). The scanner collects identifiers, calls and strings (`src/architecture_tests.rs:695`), so extend it to collect `generic_type` nodes.
2. Docs, as listed under Documentation Strategy.

### Commits

**Commit at each major change, as it is finished, rather than once at the end.** The operator has authorised this for the work in this plan, so there is no need to ask before each commit. It does not cover pushing, rewriting history, or unrelated changes in the tree.

Load the `committing` skill first and follow its message format. Expected commits, each with its own tests; split further where a step stands alone:

1. Accurate `auth_status` for Ollama, llama.cpp and OpenCode (Phase 1).
2. The registry's auth check, `listed_models` and the backend change, with the Lua backend, login driver and fakes (Phases 2 and 3).
3. The catalog and orchestration without their own list (Phase 4).
4. The TUI (Phase 5, step 1).
5. Print, SDK, ACP, `makima models` and the startup placeholder (Phase 5, steps 2 to 6).
6. The subagent tier fallback (Phase 5, step 7).
7. The end-to-end parity tests and the architecture test (Phase 6, step 1).
8. Docs, including `just gen-docs` output (Phase 6, step 2).
9. Fixes from the implementation review, if any.

Commits 2 to 5 change shared signatures, so they may not build alone; say so in the message when that is the case. The last commit must pass `just ci`, and carries `Closes #417`. Stage paths explicitly, and do not use a bare `git stash`: the stash is shared with other worktrees.

## Acceptance Criteria

- **AC.1** `listed_models` omits providers that are `missing`, `failed` or unchecked, keeps `saved`, `env` and `configured`, and respects the policy.
- **AC.2** Print, SDK, ACP and `makima models` list exactly the same models, with none from a logged-out provider.
- **AC.3** In the TUI, `/model` completion and fragments, the picker and `@model:` omit logged-out providers.
- **AC.4** A provider appears after a login and disappears after its credentials go, on the next refresh and without a restart. Attached sessions get the new model values in both directions.
- **AC.5** The first ACP `session/new` answer already omits logged-out providers.
- **AC.6** The current model stays selectable and shown when its provider is hidden.
- **AC.7** Ollama and llama.cpp set up only by their host variable, and OpenCode with `enable_free_models`, report a usable state.
- **AC.8** A provider with neither `auth_status` nor login methods is listed. One with login methods and no credentials is not.
- **AC.9** A slow auth check delays neither a headless start past the bound nor other providers' models, and its result still reaches sessions already open.
- **AC.10** With nothing logged in, the TUI still starts on the login screen.
- **AC.11** Production code cannot build a model list from anything but the registry's function.
- **AC.12** Docs match the behaviour and generated docs are current.
- **AC.13** An SDK `set_model` with a bare id still resolves while that provider's check is pending.
- **AC.14** A subagent tier resolves to the model the user assigned to it, then to the agent's own provider, then to a logged-in one, and never to another provider that is logged out, even when the user's tier override points there. It respects the user's other tier assignments and never exceeds the parent's tier.
- **AC.15** When no logged-in provider has the tier, the subagent uses the parent's model. An unavailable exact `model` still errors.

## Test Strategy

| AC | Test | Layer |
| --- | --- | --- |
| 1 | `listed_models_follow_auth_state` (`#[test_case]` per state plus unchecked), `listed_models_respect_policy`, in `registry.rs` | unit |
| 2 | `logged_out_providers_are_listed_nowhere` in `tests/frontend_parity.rs`, one case per front end | end to end |
| 2 | `model_fragment_ignores_logged_out_providers`, same file: `/model claude-opus` fails in Print, SDK and ACP with the text `no model matches`, since an ambiguous match also fails | end to end |
| 3 | `logged_out_provider_is_hidden_from_every_tui_list` in `makima-ui/src/event_loop/tests/discovery.rs`: asserts picker text, `/model` completion, `target_models` and `completion_ctx` | event loop |
| 4 | `auth_change_updates_the_listing` in `registry.rs`: a fake's state flips between two `fetch_all` runs; checks `listed_models` both ways | unit |
| 4 | `a_round_publishes_changes_it_did_not_make` in ACP `server/tests.rs`: `registry.check_auth()` records a change first, then a round runs, and the client still gets the update | integration |
| 4 | `lost_credentials_shrink_the_client_catalog` in ACP `server/tests.rs`, next to `discovery_reaches_the_root_its_catalog_and_the_client` | integration |
| 4 | `login_and_logout_move_a_lua_provider_in_and_out` in `makima-lua/tests/providers/auth.rs`, with real credentials files | integration |
| 4 | `login_outranks_an_older_pending_check` in `makima-agent/src/login.rs`: a gated check that answers `missing` is released after `drive_login` succeeds, and the provider stays listed | unit |
| 5 | `first_session_answer_omits_logged_out_providers` in `tests/frontend_parity.rs`: reads `configOptions` from the `session/new` result | end to end |
| 6 | `hidden_provider_keeps_the_current_model` in `discovery.rs`, and the same assertion on option values in the ACP shrink test | event loop, integration |
| 7 | Extend `auth_status_counts_a_configured_host` in `local_server.lua`; add `free_models_count_as_configured` in `opencode.lua` for Zen and Go | Lua spec |
| 8 | `status_without_a_check_follows_login_methods` in `makima-lua/tests/providers/auth.rs` | integration |
| 9 | `slow_check_does_not_hold_back_discovery` and `callers_join_the_pending_check` (one backend call for two rounds) and `check_records_without_a_caller` (the only caller is dropped, the gate opens, the result is recorded) in `registry.rs`, with a channel-gated fake | unit |
| 9 | `busy_session_does_not_hold_back_the_picker` in `makima-ui/src/event_loop/tests/discovery.rs`: one session's option lease is held, and the picker still updates | event loop |
| 9 | `print_starts_past_a_check_that_never_finishes` in `src/print/tests.rs`: the session opens and lists the other provider | integration |
| 9 | `late_check_reaches_the_open_session` in ACP `server/tests.rs`: a gated check outlasts the bound, is released after `session/new`, and the client gets the option update | integration |
| 9 | `hung_check_becomes_failed` in `registry.rs`, with a shortened timeout: the next call starts a new check | unit |
| 10 | `startup_placeholder_ignores_auth` in `registry.rs`, and `nothing_logged_in_asks_for_a_login` on the function extracted from `build_stack`, with a fake registry | unit |
| 13 | `bare_model_id_waits_for_a_pending_check` in `src/sdk_mode/tests.rs` | integration |
| 14 | `tier_fallback_skips_logged_out_providers` in `registry.rs`, `#[test_case]` for a logged-out first provider, an override on a logged-out provider, an override on a usable one, a first usable provider the policy rules out, and one whose only weak model the user assigned to another tier | unit |
| 14 | `subagent_tier_skips_a_logged_out_provider` in `makima-lua/tests/agent_handles/authority.rs`, next to `trusted_command_handler_resolves_weaker_model_tier`: the parent's provider has no weak model, the first registered provider is logged out and has one, the second is usable and has one. A second case gives the parent's provider a weak model that the user assigned to strong, which must not be picked | integration |
| 15 | `subagent_tier_falls_back_to_the_parent_model`, same file: no usable provider has the tier, and `resolve_model` returns the parent's model; an exact model of an unknown provider still returns an error | integration |
| 11 | `model_lists_come_from_the_registry` | architecture |
| 12 | `committed_docs_match_sources` (`makima-docgen`) for generated pages; the operator reads the hand-written edits | generated, manual |

For AC.14 and AC.15, `FixtureOptions` (`makima-lua/tests/agent_handles/mod.rs:596`) gains a field for the root's registry and model; today the root always gets `test_providers()` (`tests/support.rs:237`).

For the parity test, add a Lua command to `parity_commands()` that prompts with the specs from `available_models`; the mock server then records the list each front end saw. The expected value is one shared constant, the two `mock` models, and the CLI case compares stdout with it. `makima_command` clears the environment and sets a temporary `HOME`, so every other provider is logged out. It does set `OLLAMA_HOST` to a dead address, which also covers a usable provider with no reachable models.

Existing tests that store straight into `catalog.models()` or `available_models` (UI `targets.rs`, `focus.rs`, `discovery.rs`, `turns.rs`, `config.rs`, `at_completion.rs`, `app/tests/mod.rs`, `event_loop/tests/mod.rs`, `approval/tests.rs:129`, `components/arg_completion.rs:604,701`, `components/command.rs:3282,3367`, `command_runtime.rs:403`; ACP `server/tests.rs:5629,5660`; SDK `tests.rs`) must build a registry with those models instead. `makima-lua/tests/providers/api.rs:723,745,766` and `makima-ui/src/event_loop/tests/models.rs:130` need the new `fetch_all` and `ModelBatch`. `src/print/tests.rs:955` uses `discover` in place of `discover_from`. `refresh_keeps_catalog_and_recents_through_slow_provider_failure` keeps its purpose, with the two models as curated descriptors and list equality in place of `Arc::ptr_eq`.

No timing sleeps: gate slow checks with channels, and compare against the bound with a check that never finishes.

Run `just check` and `cargo nextest run -p <crate>` while iterating, then `just ci`.

## Review Strategy

Before handoff: a `plan_reviewer` pass; fix or rebut its findings, and repeat after any critical or high one.

After implementation and `just ci`: dispatch a `general` subagent to review the diff against this plan and `AGENTS.md`. Ask it to look for any remaining way to list models outside `listed_models`, auth recorded from an unsaved login, blocking calls on the UI thread, and lost republishes. Fix or rebut every finding, and repeat while any is critical.

## Documentation Strategy

- `makima-lua/src/api/provider.rs`, the `register_provider` doc: `auth_status` decides whether models are listed, and what happens without it (AC.8).
- `makima-docgen/src/gen_providers.rs` "Model picker": only providers you are logged in to are listed; `makima auth status` shows the rest.
- `makima-docgen/src/gen_commands.rs:236`: the `/model` list covers logged-in providers.
- `site/docs/content/cli/_index.md` `makima models`: the same rule, each provider printed as soon as it has answered.
- `site/docs/content/acp/_index.md:41`: replace "All configured providers appear" with the rule, and say a new session re-checks logins.
- `makima-lua/src/api/agent.rs`, the `resolve_model` doc: `tier` looks at the agent's provider, then at logged-in ones, then returns the parent's model.
- `makima-docgen/src/gen_providers.rs` `TIER_PICKER_NOTE`: an override on a provider you are not logged in to is skipped.
- `AGENTS.md`: under Providers, state that every model list comes from `ProviderRegistry::listed_models`, every cross-provider tier pick from `fallback_for_tier`, and that front ends keep no copy.
- Run `just gen-docs`. Follow the docs tone rules: no em-dashes, no emojis.

## Risks, Blockers, and Required Decisions

- **Decided:** `makima models` and ACP follow the rule, through one shared implementation.
- **Decided:** the tier fallback is in scope, and a tier no logged-in provider has uses the parent's model.
- **Decided after the review:** the model the user assigned to a tier comes before the agent's own provider (see #89). One function, `search_tier`, replaces `fallback_for_tier` and the separate lookup on the agent's provider in Phase 5, step 7.
- **A cheaper tier can cost more than expected.** With one logged-in provider and no weak model there, a "weak" subagent runs on the parent's model. The same happens for a moment at startup, while checks are pending. The log line shows it.
- **Transient failures hide a provider.** `claude-agent` checks by starting Claude Code, so a timeout reads as `failed`. The next refresh or picker open re-checks it. This matches the issue's rule.
- **More Claude Code starts.** Each refresh now probes status as well as models, though never twice at once. A success is cached for 60 s (`PROBE_TTL_SECS`), a failure is not. If it is noticeable, share one probe between the two in `claude_agent.lua`.
- **Late providers in headless runs.** Where Claude Code is installed, its probe usually outlasts the bound, so a headless start or `session/new` can take up to 500 ms longer. The result then arrives through an option update, which a client that ignores updates will miss until the next session.
- **A login elsewhere during a pending check.** A refresh that joins a check begun just before an outside `makima auth login` shows the older answer until the next refresh or session. `/login` inside Makima is not affected (`Entry::accept`).
- **The list can shrink.** It now follows the latest discovery instead of a grow-only union. `compat.merge` keeps curated rows, so this mainly affects Copilot, Stencil and Claude Code, and matches what `makima models` prints today.
- **Auto-detect reach.** The Phase 1 and AC.8 states also feed startup auto-detect. The two bundled cases carry no tiers and cannot be chosen; a plugin provider with tiers and no login can be.
- **Cost of computing on read.** Each completion keystroke builds the id list, a few thousand short strings at worst. If a profile shows it, cache inside the registry, never in a consumer.
- **ACP rediscovery.** A provider logged in while the server runs shows its curated models in the next session; its discovered ones need a server restart, because ACP discovers once.
- No open blockers.
