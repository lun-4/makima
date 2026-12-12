# Expose model autocomplete to Lua commands via a typed `model` argument kind

## Goal

A Lua plugin command can declare `{ name = "model", type = "model" }` and get the same completion `ModelArgSource` gives `/model` today — policy-filtered model specs, then capability-filtered `key=value` option presets (trailing or `{...}`-embedded) — with no Lua-side completion callback.

## Implementation Summary

Add `ArgumentKind::Model` to `makima-commands` and thread it through every exhaustive match on `ArgumentKind`, mirroring `File`/`Directory`. Supply the provider through the existing kind-default channel (`CompletionProviders` keyed by `CompletionKind`), exactly as `PathArgSource` reaches Lua `file`/`directory` args: `makima-ui` registers `CompletionKind::Model` → the target-aware `ModelArgSource` clone in `command_palette_defaults`. No new injection slot into `makima-lua` (which cannot depend on `makima-ui`); Lua registration only learns a new type name. Invocation parsing treats `Model` like `String` (`ArgumentValue::String`, any non-empty token), so handlers keep receiving plain spec/option strings and parse them with existing helpers. Brace-embedded completion additionally requires generalizing `CompletionInput::normalized` (today gated on the `/model` command name) to trigger on a `Model`-kind active argument at any index.

Generalize `ModelArgSource::complete` so its spec/option detection is scoped to the active model argument instead of assuming `/model` layout (first arg, everything after is options). Scope boundaries: builtin `/model` keeps its `CompletionKey::Model` wiring and behavior unchanged; `StaticArgumentKind` is untouched (no builtin uses a Model kind); headless/ACP frontends that supply no `CompletionKind::Model` default simply get no model completions, same as `file`/`directory` today.

## Implementation Plan

### 0. Branch and commits

- Create branch `feat/lua-model-argument-kind` from `mistress` (`git checkout -b feat/lua-model-argument-kind`). Precondition: confirm clean worktree on `mistress` (`git status` clean, `git branch --show-current` = `mistress`) so `mistress..HEAD` measures exactly this work. Follow the repo's `feat/<slug>` convention (cf. `feat/input-visible-row-layout`); do not commit to `mistress`.
- Commit per phase-group, keeping each commit green (`just check` + scoped tests pass before committing):
  1. `makima-commands` kind + normalization generalization (phase 1) with its unit tests.
  2. `makima-lua` registration + `plugin_host` tests (phase 2).
  3. `makima-ui` source scoping + kind default + palette/source tests (phase 3).
  4. `makima-docgen` mapping (phase 4) — may fold into commit 1 or 2 if green together.
  5. Docs: `tool.rs` doc comment + regenerated lua-api page (phase 5), verified by `just gen-docs-check`.
- Final commit gate: `just check`, `just lint`, `just test` all pass on the branch tip. No push unless the operator asks.

### 1. `makima-commands`: new `ArgumentKind::Model` and generalized brace normalization

- `src/arguments.rs`: add `Model` variant to `ArgumentKind`; `From<StaticArgumentKind>` gets no new arm (static kinds unchanged). `parse_value`: `Model => ArgumentValue::String(token)` like `String` (empty-token rejection, if any, matches `String` exactly — do not add spec validation; completion is advisory, execution validates). `type_name()` returns `"model"` (surfaces in Lua `ctx` and parse errors). These are the only two exhaustive `ArgumentKind` matches needing a `Model` arm (`parse_value` ~:621, `type_name` ~:107); add arms directly, no helper.
- `src/completion_providers.rs`: add `CompletionKind::Model`; map `ArgumentKind::Model => Self::Model` in `From<&ArgumentKind>`.
- `src/completion.rs::CompletionInput::normalized` (currently ~:606): generalize beyond `/model`. Today it returns early unless `command == MODEL_COMMAND_NAME`, forces `argument_index = 1` (:630), and the cursor derivation in `complete_input_with_sink` (:719-725) special-cases index 1. Change the trigger to "the active argument is a model argument" — i.e. `/model` (positional schema: first arg variadic `String`) **or** the descriptor at the active index has kind `Model` — preserving the input's effective `argument_index` instead of forcing 1, and deriving the cursor from `argument_range.start + argument.len()` whenever normalization applied (track via the normalized result, not by comparing to index 1). `normalized()` today takes only `(command: &str, cursor)` with no schema input; extend its signature to take the active descriptor's kind (or a precomputed `is_model` flag): the palette already resolves the descriptor (`command.rs` ~:691-698) and `complete_input_with_sink` has the session schema via `state.command.spec()`. Both call sites must be covered: palette (`makima-ui/src/components/command.rs` ~:681) and session (`complete_input_with_sink` ~:726). The `{`-prefix guards (no `}` after open, no quotes before open) stay, now scoped to the active token's preceding span rather than the whole arguments prefix.
- Audit every other exhaustive `ArgumentKind` match the compiler surfaces (validation in `arguments.rs`, `completion.rs` provider selection) and give `Model` the `String` treatment unless noted below.

### 2. `makima-lua`: accept `type = "model"` at registration

- `src/api/tool.rs`: `parse_argument_kind` accepts `"model"` → `ArgumentKind::Model` (non-enum key set `ARGUMENT_KEYS` applies; `choices` rejected as today for non-enum). Set `ARGUMENT_TYPE_ERR` exactly to `"register_command: argument 'type' must be string, integer, enum, file, directory, or model"`.
- Value conversion already handles it: `ArgumentValue::String` → Lua string in `runtime.rs` (`to_lua` closure) and `api/completion.rs` preceding-argument conversion — no change needed, but confirm no exhaustive match elsewhere breaks.
- `get_items`/`items` completion tables on a `model` argument keep working: policy semantics (`Replace`/`Extend`/`Default`/`Disabled`) already compose custom provider + kind default in `makima-commands/src/completion.rs::providers_for`. No Lua-side model code.

### 3. `makima-ui`: generalize `ModelArgSource` and supply the kind default

- `command_runtime.rs`: retain the target-aware clone (`model_completion.with_targets(...)`, currently a local moved into `StandardCompletions` at ~:145-152) as a field, e.g. `pub(crate) model_completion: Arc<ModelArgSource>` — `Arc::clone` it before the move into `StandardCompletions`, alongside `path_completion`. Same `Arc` continues to feed `StandardCompletions` for `/model`.
- `app/mod.rs::command_palette_defaults`: add `.with(CompletionKind::Model, Arc::clone(&runtime.model_completion) as Arc<dyn CommandCompletion>)`.
- `components/arg_completion.rs::ModelArgSource::complete`: scope detection to the active argument.
  - Preceding values: only values belonging to the active model argument count. For a variadic model argument, its earlier values are the same-named `ParsedArgument` in `context.preceding_arguments` (name == `context.argument_name`). For a non-variadic model argument, there are no preceding model values; earlier arguments (any kind) must not be mistaken for a named model or already-used options.
  - Brace detection: find `{` within the active token's preceding span (token start → `argument_range.start`), then take the token immediately before it as the named model — not `context.arguments[..range.start]` globally (today's ~:232 `rfind('{')`), so an earlier argument containing `{` cannot flip the model arg into embedded-options mode. After phase 1 normalization, `range.start` sits inside the braces and `context.argument` is only the option fragment; the span search and embedded-range computation must account for that.
  - The `/model` path (variadic, first position) must reduce to exactly today's behavior: named-model detection, duplicate suppression, embedded span computation, pinned-target filtering, unset-target unconstrained options.
  - Note the policy interaction this creates for non-variadic model args: kind-default completion runs under `CompletionPolicy::Default`, so with no custom provider the model source is the sole provider — options-typed-as-separate-tokens only complete when the model arg is variadic; brace syntax completes in both positions. Document this in the Lua API docs (phase 5).

### 4. `makima-docgen`: recognize the new type in bundled-plugin extraction

- `src/lua_util.rs`: map `"model"` → `ArgumentKind::Model` beside `file`/`directory` (line ~397), and set the error string exactly to `"registration argument \`type\` must be string, integer, enum, file, directory, or model"`. Keeps static extraction of `register_command` calls consistent with runtime parsing.

### 5. Documentation

The lua-api page is generated (`makima-docgen/src/gen_lua_api.rs` from `makima-lua` doc comments) — do not hand-edit `site/docs/content/lua-api/_index.md`.

- `makima-lua/src/api/tool.rs` `register_command` doc comment: add `model` to the type list (~:1029), state that `model` values are strings (spec plus optional options), that defaults are "enum choices in the core, file or directory discovery and model specs/options in the TUI" (~:1088), and that completion is absent in frontends supplying no model default. Then run `just gen-docs` and commit the regenerated page.
- Note the non-variadic limitation (phase 3): trailing `key=value` options complete only on a variadic model argument; brace form completes in any position. Handler receives the raw string in `opts.values`/`fargs` and parses it itself.
- AC: `just gen-docs-check` passes with no diff beyond the intended regeneration (see AC.6).

### 6. Tests

New tests per the Test Strategy table below. Update existing fixtures that enumerate argument types (error-string assertions in `makima-lua/src/api/tool.rs` tests / `plugin_host.rs`) rather than deleting them. Split AC.4's headless half into one harness: register via Lua in `plugin_host.rs`, open completion with default `CompletionProviders`, assert empty — covering registration and empty-completion in a single test (`model_kind_without_frontend_default_completes_empty`).

## Acceptance Criteria

- AC.1: A Lua command with `{ type = "model", variadic = true }` registered via `makima.api.register_command` exposes, in the TUI palette, the same candidates `/model` offers for the same input and target: policy-filtered specs first, capability-filtered `key=value` presets (no duplicates) after a spec is named, options for the target's current model when none is named. Brace-embedded inputs insert only the option fragment, preserving `spec{`. → `model_kind_completion_matches_model_builtin` (source-level parity, `arg_completion.rs` tests) **and** `model_kind_brace_completion_inserts_option_only` (palette-level, `command.rs` tests driving `sync_arguments`, following the existing brace `test_case` pattern there).
- AC.2: A non-variadic `model` argument at a non-first position — schema `[string, string, model]` (model at index 2, not just 1), preceded by arguments including one containing `{` or `key=value`-shaped text — completes specs and brace-embedded options based only on its own text; preceding arguments do not leak into named-model or duplicate detection, and normalization preserves the effective index so the `Model` kind-default (not an earlier descriptor's) is selected. → `model_kind_completion_scoped_to_active_argument` (source-level, `arg_completion.rs` tests) **and** the palette-level brace test above with the index-2 schema.
- AC.3: Invocation parsing: a `model` argument accepts any non-empty token (spec, `key=value`, `spec{...}`) and reaches the Lua handler as a plain string in `opts.values`/`fargs`; invalid schemas (unknown type rejection message, `choices` on a model arg) error as before. → `model_argument_kind_parses_as_string` (`makima-commands`), `register_command_model_argument_kind` (`makima-lua` plugin_host).
- AC.4: No regression: `/model` completion matrix (`model_completion_offers_only_remaining_selection_fields` in `arg_completion.rs`, palette brace cases in `command.rs` ~:3113) passes unchanged; `file`/`directory` typed completion unchanged (path-grid tests in `arg_completion.rs`/`command.rs` relying on `PathArgSource` kind-defaults); headless registration of a `model` command succeeds and completes empty under default `CompletionProviders`. → existing suites + `model_kind_without_frontend_default_completes_empty` (`makima-lua/tests/plugin_host.rs`: Lua registration, then `open_completion_with_defaults` with empty providers, assert no candidates).
- AC.5: Docgen static extraction maps `type = "model"` in a bundled-style `register_command` call to `ArgumentKind::Model`; an unknown type still errors with the updated message. → `model_argument_kind_extraction` in `makima-docgen/src/lua_util.rs` tests (beside existing extraction tests ~:865).
- AC.6: `just gen-docs-check` passes; regenerated lua-api page lists `model` among argument types and describes TUI model completion. → `just gen-docs-check` command.
- AC.7: Work lands on branch `feat/lua-model-argument-kind` (created from a clean `mistress` per phase-0 precondition), committed per phase-group (phase 0), each commit verified green under `just check` + scoped tests at commit time; branch tip passes `just check`, `just lint`, `just test`. Nothing committed to `mistress` (`git log <branch-point>..mistress` empty); no push without operator request. → `git branch --show-current`, `git log --oneline mistress..HEAD`, `git log --oneline <branch-point>..mistress` empty.

## Test Strategy

| AC | Test | Location |
| --- | --- | --- |
| AC.1 | `model_kind_completion_matches_model_builtin`: same `ModelArgSource` fixture (seeded specs/capabilities) driven through (a) builtin `/model` registration and (b) an application registration whose arg is `ArgumentKind::Model` variadic + kind-default providers; assert identical insertion sets for inputs: empty, spec typed, `spec `, `spec thinking=` (source-level; session `complete()` passes `argument_range: None` and skips normalization, so brace insertion is covered separately). The fixture MUST use `with_targets` with a pinned target (construct an admissions map, e.g. via `PinnedCommandTarget::pin` on a test target as in `command_runtime.rs` tests) — with `targets.is_none()` the source offers every option unconstrained (`arg_completion.rs:292`), which would make the policy-filtering and current-model clauses of AC.1 vacuous. `model_kind_brace_completion_inserts_option_only`: palette test in `command.rs` tests driving `sync_arguments` on a `model`-kind command with kind-defaults, following the existing brace `test_case` pattern (~:3113); assert accepted text for `spec{thi` → `spec{thinking=high` | `makima-ui/src/components/arg_completion.rs` tests; `makima-ui/src/components/command.rs` tests |
| AC.2 | `model_kind_completion_scoped_to_active_argument`: schema `[string, string, model]` (index 2 — regression guard: forced-index-1 normalization would select the wrong descriptor, phase 1) and `[string-with-brace-text, string, model]`; completing at the model arg ignores earlier values; brace in earlier arg does not trigger embedded mode. Palette-level brace insertion at index 2 covered by the AC.1 palette test with this schema | `makima-ui/src/components/arg_completion.rs` tests; `command.rs` tests |
| AC.3 | `model_argument_kind_parses_as_string` (parse_positional round-trip incl. variadic) in `makima-commands/src/arguments.rs` tests; `register_command_model_argument_kind` in `makima-lua/tests/plugin_host.rs`: register via Lua, resolve command, assert spec kind is `Model` and handler receives string values | as named |
| AC.3 (neg) | registration error cases updated: unknown-type message now lists `model`; `choices` with `type = "model"` rejected | `makima-lua` existing error-case tests |
| AC.4 | existing `model_completion_offers_only_remaining_selection_fields` and palette brace/path-grid tests pass unmodified; `model_kind_without_frontend_default_completes_empty` (`plugin_host.rs`: Lua registration + empty-defaults completion asserts no candidates); `just check`, `just lint`, `just test` green | workspace |
| AC.5 | `model_argument_kind_extraction` | `makima-docgen/src/lua_util.rs` tests |
| AC.6 | `just gen-docs-check` passes with regenerated lua-api page | repo root |
| AC.7 | branch/commit checks per phase 0 (`git branch --show-current` = `feat/lua-model-argument-kind`; `git log mistress..HEAD` shows phase-grouped commits; `git log <branch-point>..mistress` empty; tip `just check`/`just lint`/`just test` green). Per-commit greenness is verified at commit time (run `just check` + scoped tests before each commit per phase 0) and spot-checked by the per-commit review; full retroactive re-verification (`git checkout` each commit, rerun) is mechanical but not required | repo root |

Cheapest-first per AGENTS.md: `cargo check -p makima-commands --tests`, then `-p makima-lua`, `-p makima-ui`, `just gen-docs-check` if docgen output changes, then `just test`.

## Review Strategy

Plan-mode: one `plan_reviewer` pass before `plan_submit`; fix or rebut all critical/high findings and re-review. Implementation: after tests pass, dispatch a `general` subagent to review the diff against this plan (especially: `/model` behavior preservation, scoping logic in `ModelArgSource`, no new `makima-lua` → `makima-ui` dependency); fix or rebut all critical findings and re-review until clean. Per-commit review additionally checks each phase-group commit is green and scoped as listed in phase 0.

## Documentation Strategy

User-facing: the `register_command` doc comment in `makima-lua/src/api/tool.rs` is the canonical source; `just gen-docs` regenerates the lua-api page from it (phase 5), and generated tool/command docs pick up `model` via docgen once `lua_util` maps it. Repository-facing: no `AGENTS.md` change needed — the kind-default pattern is already the documented route for `file`/`directory`; optionally note in `makima-ui` crate docs that `CommandRuntime` retains `model_completion` for palette defaults. No new doc files.

## Risks, Blockers, and Required Decisions

- **Kind-default is frontend-supplied, palette-only today.** Only `makima-ui` calls `open_completion_with_defaults` with real defaults; ACP/headless/print/sdk paths open with empty defaults and will silently offer no model completions. Accepted: identical to `file`/`directory` today, and `/model` in those frontends already falls back to `EmptyCompletion`. If reviewers want headless parity, that is a separate frontend-wide change, out of scope here.
- **Generalizing `ModelArgSource` and `CompletionInput::normalized` risks `/model` regressions.** Mitigation: AC.1 demands byte-identical candidate sets and brace insertion between builtin and kind-default paths, AC.2 guards index ≥ 2, and the existing test matrix must pass unmodified (AC.4). If scoping proves entangled, fallback is branching on `context.argument_kind == Some(Model)` vs the legacy `CompletionKey` path inside `complete`/`normalized`, keeping the legacy branch untouched.
- **Non-variadic model args limit option completion to brace form.** This is inherent to positional parsing (trailing `key=value` tokens bind to following arguments), not a bug; documented in phase 5. Users wanting trailing options declare `variadic = true` (typically last).
- **Exhaustive-match surface is wider than the two known sites** (`type_name`, `parse_value`, `CompletionKind::from`, docgen, Lua error strings, palette kind checks in `command.rs` that gate path-grid behavior on `File|Directory` — those correctly exclude `Model`). The compiler enumerates them; `just check` per crate is the verification.
- No blockers requiring operator decisions; surface and scope were decided with the operator (typed kind, full source behavior).
