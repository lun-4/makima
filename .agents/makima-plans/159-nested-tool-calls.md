# 159: One tool call model for every caller

## Goal

A tool call is one thing, whoever makes it: the model, a `batch`, or a `code_execution` script. It has an identity, an origin, a lifecycle and a saved record, all owned by the kernel. Frontends draw the tree of calls in their own way. Plugins decide which calls to make, and do not draw them.

This gives the widget protocol of #159 a call tree to sit on. The body of a call stays a buffer of styled lines, which is the next step of #159 and has its own PR.

## Current state

- Every call goes through `tool_dispatch::run`. Nested calls enter from `makima-lua/src/api/agent/relay.rs:118` with an empty id. Five `origin.is_model()` checks in `tool_dispatch.rs` drop their events.
- `ToolContext.tool_use_id` has three jobs: the address of UI events, the key of a spawned subagent's transcript, and the test for "was this agent spawned by a tool call". A nested call runs on a copy of its parent's context, so `to_tool_context` blanks the id (`makima-lua/src/api/util/ctx.rs:131`). A subagent spawned inside a batch therefore gets a made-up transcript key, and a child's permission prompt names no call.
- `live_sink`, `ToolLive` and three `call_tool` callbacks carry live output around the missing id. `batch` is their only user.
- `batch` tracks, lays out, click-routes, saves and restores its children in Lua. `code_execution` shows nothing of its calls.
- `CallScope` (`makima-agent/src/calls/call_scope.rs`) holds a call's id, a unique key, tool, summary, agent and cancel subtree. Only the model's calls have one.
- A call's output is saved when the call ends, in a map keyed by the provider's id. Provider ids can repeat, and the second output is then dropped (`journal.rs:1262`).
- The transcript's height is cut to `u16::MAX` (`resolve_scroll`). Past row 65,535 newer output is off screen and cannot be reached.

## Requirements

- `batch` children show open. `code_execution` calls show collapsed.
- The TUI, ACP and SDK all show the tree, collapsed calls included.
- A script's calls are saved with header, status and capped output.
- A batch saved by an older version shows its output as plain text.
- Output hooks get structured output.
- Plugin, hook and SDK APIs may break. The text a tool returns to the model may not change.
- One PR, on `philpax.more-visible-turns`.

## Principles

1. **The scope holds the state, and events announce changes to it.** Anything a frontend can draw is readable from the scope while the call runs, and from the journal once it ended.
2. **The kernel stores facts, not appearance.** Whether calls are open, how far they indent and how many are drawn belong to the frontend.
3. **A tool declares what the host needs to know, and the host does not refer to it by name** (#402). A user plugin can do everything `batch` does.

## Design

### Calls (`makima-agent`)

```
CallScope  batch             origin: Model
|-- CallScope  bash          origin: Nested(batch)
`-- CallScope  my_script     origin: Nested(batch)
    `-- CallScope  read      origin: Nested(my_script)
```

**Identity.** Every dispatched call has a `CallScope` and one id, unique in the session. Events, records, history, hooks and frontends all use it. A nested call gets a `MakimaId`. A model call keeps the provider's id, unless the session already holds that id. It then gets a suffix (`call_0-2`).

The id is settled in `stream_with_retry` (`agent/streaming.rs`), which already rewrites tool names in the events and in the finished message. Both take ids from the journal, which hands each one out once per session, histories and records of older sessions included. A stream attempt keeps the pairs it handed out. The finished message takes its ids from them by provider id and occurrence, since providers may announce calls in another order than the message lists them. A tool use that was never announced takes a new id. A codec does not change an id that it has announced: `chat_completions` and `responses` can do so when the server sends the id late, and get an id of their own from `codec.tool_id` if none came with the name. An empty id counts as none. An agent without a journal, which is a temporary one, draws ids from a set of its own, and its calls are not saved. The provider sees the same id in the call and in its result, and the message is rewritten before it enters history, so the request prefix does not change later.

**Origin.** `CallOrigin` lives on the scope and is one of:

- `Model`
- `Nested(parent)`: made by a tool that runs as part of a call
- `Plugin`: made with no call around it, such as from a compaction strategy

It is stored, not inferred from a missing parent. Loading MCP tools, tool claims and moving to the background need `Model`. #371 can add an origin for calls that an external agent reports.

**State.** The scope holds input, summary, header, annotation, usage, status, live buffer, the `children` role its tool declares, and its children, next to what it holds now. The actor already registers each model call (`actor/calls.rs`), so the whole running tree is reachable from the session. `AgentManagerHandle::running_calls()` returns it, and `SessionHandle` forwards it. A frontend that rebuilds its rows reads it first, and takes from the journal only what does not run. #120 can build the reconnect of a client on the same operation.

**Context.** `ToolContext.call` replaces `tool_use_id`. Two constructors replace `to_tool_context`:

- `for_child(scope)` for a nested call
- `for_template()` for the contexts that agent templates keep (`spawn.rs:287,310,734`, `reactivation.rs:165`, `handles/mod.rs:52`, `agent_methods.rs:1137`), which hold no call. `targets.rs` uses it too.

`managed_turn.tool_call` stays the outermost call, because waiting for a turn listens for that call's move.

**End.** `CallScope::settle(outcome)` is the only way a call gets its outcome. Within one run of a call the first outcome wins. `settle` also decides who the result answers: `Turn`, `Background` or `Parent`.

- *Order.* `settle` takes the outcome, records it, and then closes the gate for moves, which decides who the result answers. A result for the turn releases the call's registration and is handed over under the suspension guard. A result for the background goes to the registration, which queues it for the agent. The event goes last. This is the order of `execute_tool_calls` (`tool_dispatch.rs:1514-1542`). A nested call has no registration and no gate.
- *Locks.* `CallScope::end()` stays, and only cancels. The actor calls it under its own lock (`cut.rs:573`, `calls.rs:212,241`), where `settle` would deadlock. `settle` holds no scope lock while it takes the actor's lock, and takes that lock before the suspension guard, never inside it.
- *Subtree.* A parent settles its open subtree after its own handler has replied. A batch that is cancelled can therefore still replace a child's reason with late partial output.
- *Dropped tasks.* A nested call's future can be dropped inside a Luau GC sweep. Its guard only cancels it, as `CallGuard` does, and holds no `Lua`. Its parent settles it with the rest of the subtree. A call that a script drops therefore shows as running until the script ends. The outermost call's guard belongs to a Rust task, so it settles directly.
- *Cancelled turns.* The dispatcher settles the scopes it holds before it returns, after `end_calls` has released the actor's lock. It does not leave this to the guards, which run at a later time. The journal and the frontends ignore an end for a call they do not know.
- *Repeated runs.* A suspended turn, and a turn that was cancelled while restarting and got no new input, leave their calls to run again on the next resume. The call is then opened again under the same id, and sends `ToolPending`, since no provider stream announces it. That replaces the earlier run and everything under it, whatever the earlier run had recorded: the journal drops the subtree, and a frontend that gets `ToolPending` for an id it knows resets that row and its children.
- *Interrupted calls.* Some calls are closed in history without running again: a call that cannot be resumed (`tool_dispatch.rs:1423`), the calls of a cancelled turn (`history.rs:853`), and calls closed when a session is recovered (`recovery.rs:945`, which returns the ids it closed to the caller that holds the records). Each of these places also records an end with the text it gives the model. The call is not opened again, so it keeps the children that had ended. This end replaces one that the earlier run had recorded, so the record agrees with what the model is told. If the call was never opened, it is opened and ended.
- *`Plugin` calls* and everything under them are not saved, and send only permission requests and questions, which need an answer. Nothing has to settle them.
- An edit that finishes after its call was cancelled is reported as cancelled, with a note that it may have completed.

**Background.** `move_to` refuses a call whose origin is not `Model`. When an outermost call moves, the open permission prompts of its whole tree are withdrawn. A call in a moved tree is refused only if it needs a prompt. `PermissionManager::enforce` takes the outermost scope. It checks for a move after the rules and before the prompt, and withdraws an open prompt when the call moves. This replaces the checks and the withdrawal around its two callers (`tool_dispatch.rs:1217-1257,1290-1316`), and covers `makima.agent.permission_prompt`, which has neither. It applies to model calls as well: a moved call that a rule allows runs, and is not refused.

**Events.** Every event about a call carries `CallRef { id, parent, root }`: `ToolPending`, `ToolStart`, `ToolExecutionStart`, `ToolDone`, `LiveToolBuf`, `ToolSnapshot`, `ToolHeaderSnapshot`, `ToolAgentLink`, `PermissionRequest` and `Question`. `ToolStart` also carries the `children` role. `PermissionRequest` also carries the tool and its input, so the maps that ACP and the SDK keep to look them up go. `ToolDone` also carries who it answers, and replaces `BackgroundDone`. A nested call sends its own `ToolPending`, since no provider stream does. One function sends each event.

Wildcard match arms hide consumers from the compiler, so each one is listed here:

| Consumer | Nested calls | `answers: Background` |
|---|---|---|
| TUI app (`app/mod.rs`) | plan-write detection applies; the row of a subagent, its usage, name and model are found by call id in any chat, not only the first | handled before the run filter, by `root`, for the call and its children. Only the outermost call has an entry in the task picker |
| TUI chat | children of the row named by `parent`. They do not flush the reply that is streaming | finishes the row |
| Subagent relay (`relay.rs`) | forwards every event, `ToolPending` included, so a call that fails before it starts still shows | passes after the agent detached, by `root` |
| Autocmds (`agent_autocmd.rs`) | fire, with `parent_id` | fire, with `background = true` |
| ACP pump | same translation as model calls | finishes the call, which no event does without this change |
| SDK | `tool_call` message, and no entry in the assistant stream | `tool_call` message |
| Print | ignored | ignored |

**Warm handles** are kept for model calls only. A nested call restores on click, so a long script cannot evict the rest.

**Loop detection** compares input exactly for tools that declare `children` (see below), in place of the check for the name `batch` (`tool_dispatch.rs:80`). The change is made in phase 4, when `batch` declares it.

### Storage (`makima-storage`, `journal.rs`)

A call has its own record, `SessionRecord::Call { id, op }`:

| `op` | Written | Holds |
|---|---|---|
| `Opened` | when the scope is created | parent's id, agent, tool, summary, `children` role, and the input of a nested call |
| `Ended` | by `settle`, or where history closes the call | output, `is_error`, annotation, usage, duration, written path, and whether the tool replied or the host ended the call |

- Everything joins on the id. A history row, a child and a frontend's row name the same call, through rewind, compaction and a subagent that starts from a copy of its parent's history.
- An `Opened` for an id that is already there replaces that call and its subtree.
- A call that was opened, never ended and does not run is shown under its parent, at any depth, as an error with the text "interrupted". A crash loses only the output of calls that were still running.
- The record replaces `Out` for new calls. `Out` is still read, for sessions from before this change.
- `write_full_session` writes a parent before its children, and `Opened` before `Ended`.
- Input and summary are the ones before input hooks, as history keeps for the model's calls. A header is not saved, because it is built after the hooks. A value a hook injected is therefore not saved.
- `SessionJournalSnapshot.calls` holds calls and their indexes in one shared value, in place of `tool_outputs`. It is what the loader, `write_full_session` and the snapshot copies (`journal.rs:324,510,2065,2870`) carry.
- The log format stays at version 4. An older build refuses a session that contains the new record, with the message it has for unknown records.
- Limits: an output is cut at the tool output limits. A new setting, `agent.max_nested_output_bytes` (default 1 MiB), bounds the saved input and output of all calls under one model call. Past it, records keep everything but input and output. No record is dropped.

### Lua API (`makima-lua`)

- `register_tool` takes an optional `children = "result" | "steps"`, for a tool that calls other tools. `"result"` means the calls are what the tool has to show. `"steps"` means they are how it got there. A frontend treats the calls of a tool that declares nothing as steps.
- `makima.agent.refuse_call(ctx, tool, input, reason)` records a nested call that is not run. It ends as an error with no run, like a call whose permission was denied.
- `call_tool` loses `on_live_buf`, `on_annotation` and `on_usage`. `ToolLive`, `live_sink` and `makima.ui.call_label` go. A nested call publishes its buffer the way a model call does.
- What only a plugin that draws the calls of others needed goes too, since it assumes painted terminal lines: the `state` that `call_tool` returned, `header` and `restore` on the table of `get_tool`, `buf:on("change")` and `buf:click`.
- The `task` plugin's activity feed skips events with a `parent_id`, from phase 3 on.

### Plugins

- `batch` declares `children = "result"`. It recognizes a nested batch by the name it is registered under, and not by the literal `"batch"`. It keeps normalization, the limit of 25, the ban on nested batches (both through `refuse_call`), concurrency, cancel and deadline reasons, and the text for the model. Its layout, click routing, buffers, `state` and `restore` go.
- `code_execution` declares `children = "steps"`.

### TUI (`makima-ui`)

- **Rows.** Document rows are `u32`: `scroll_top`, total lines, segment heights, `wrap::total_rows`, `RowWalk`, the scrollbar's content length and `WinView`. Screen rows and columns stay `u16`. Drawing and copying start at the source line that `RowWalk` finds, so the offset given to ratatui stays within one line.
- **Tree.** `DisplayMessage` and `Segment` have children. The flat lists keep one entry per message, so `msg_index` does not shift when a child arrives.
- **Row names.** A row is named by its message, its call id, or the instructions of a call id. Scroll anchors, search results and the highlighted row use that name and not an index. The view anchors to the nearest row with a name, which skips spacers. An anchor inside a batch holds its child in place when the children above it wrap differently. Stale flags and reflow work per row.
- **Rebuilding.** Rows are built from the running calls first and from the journal for the rest, on resume, rewind, fork and a history change. A running call keeps its buffer and its background mark. If a rewind cuts the message that holds a background call, the call stays in the task picker and has no row.
- **One row builder.** A row is built by one function, from a running call or a saved one, at any level.
- **Layout.** Children indent by `GUTTER`, for at most two levels. Each segment has its own left edge and width, which heights, drawing, selection and copying use. `"result"` children are full rows, one blank row apart. Their parent draws its plain output only if it has no children, or if the host ended it and not the tool, so an empty, denied or interrupted batch still says why. `"steps"` children are one line, `▸ 12 calls, 1 failed`, and no segment exists for them until it is opened. It opens to one-line rows, and each row opens to its body.
- **Bodies** of finished calls come from the restore path, by id. A step is restored when it is first opened. A call whose input or output was not saved says so in its body. The cap on watched buffers counts outermost calls.
- **Clicks** go to the innermost call. **Search** has an entry for every call, steps that are not open included, and opens what is needed to show a match. **Failing** a call fails its subtree. A stream retry leaves background calls alone, as they do not belong to the turn.
- **Instruction rows**, the files a `read` loads, are child segments of the `read`. The `__inst` ids and their cases in insertion, reflow, clicks and search go.

### ACP and SDK

- **ACP.** One translation serves live calls, replayed calls, and nested ones. `SessionHandle` hands the saved calls to `replay_history` next to the messages, so a resumed session shows titles, locations and diffs, in the order of the text around them. A call without a record is replayed as text. An id that the client already knows gets an update and not a second announcement, and the children of a call that will run again are left out. Each message for a nested call carries `_meta.makima.parentToolCallId`, repeated because ACP does not merge `_meta`. ACP shows the calls of the root agent only. A permission request can come from any agent, and carries its input in every case.
- **SDK.** Every call, the model's included, sends a top-level `tool_call` message when it is pending, started and done: id, parent id, registered tool name, kind, status, input, output, duration, and the `parent_tool_use_id` that the other messages of a subagent carry. This is the shape #405 asks for, sent next to the existing messages until #405 replaces them. `can_use_tool` requests carry the real id and input.

### Output hooks

- A hook on `tool.<name>.output` runs for every tool. It gets `{ text, is_error, trailer?, output?, state? }`. `output` is the structured output. `text` leaves out appended instructions, as now.
- `output` is there only for shapes with fields of their own, such as a diff or a file. Plain text, Markdown and directory listings have just `text`, and keep their shape when it changes.
- What the hook returns is the result. A missing `output` or `state` is dropped, and the call is then shown, saved and restored from `text`. If `text` changed and `output` or `state` did not, they are dropped as well. This applies to the value that each layer passes on, so one layer cannot keep what another removed. A missing `is_error` keeps its value. An answer without `text` changes nothing and is logged. Instructions are kept in every case.
- An image has no `output`, and keeps its pixels whatever the hook returns.
- A layer that returns nothing, and gives no reason to stop, leaves the value as it stands at that layer: the result of `prev` if it called it, and otherwise what the rest of the chain makes of the layer's input. At present such a layer discards what the layers around it changed (`slot.rs:276`, `hooks.rs`), so a hook that only observes undoes a redaction. The rule holds for input hooks as well.
- Layers edit one shared table, so "changed" is judged against a copy taken before each layer runs, for the value it gives to `prev` and for the one it returns.
- An `output` that does not parse fails the call with an error that names the hook.
- Output limits apply to `text` after the hook. Structured output is not limited, as now. The error for output that is both limited and unfilterable goes, because every output can be filtered.
- The text of a diff is its summary, so a hook that wants to redact a diff edits `output`. The hooks page says so.
- A hook sees the output of its own tool. Calls inside a batch pass the hooks of their own tools.

### Dead code

`AgentEvent::ToolOutput` and `AgentEvent::BackgroundLost` have no sender outside tests. `interpreter_bridge::dispatch` and `Session::prune_orphans*` have no caller outside tests. All go, with the code that handles the two events. `DisplayMessage.live_output` stays, because the `!` shell command fills it.

## Phases

Each phase is one or more commits. The workspace compiles after each. `just ci` has to pass on the last.

| # | Phase | State after it |
|---|---|---|
| 1 | `u32` rows | long transcripts scroll |
| 2 | Dead code | no change in behavior |
| 3 | Calls: scope, origin, contexts, events, `settle`, background, storage | nested calls are recorded and announced. Frontends skip events with a parent, except permission requests and questions, which need an answer. `for_child` still clears `live_sink`, so `batch` works as before. The `task` feed skips nested calls. ACP finishes background calls |
| 4 | Tree in the TUI, Lua API, port of `batch` and `code_execution` | the TUI draws children, and `batch` does not |
| 5 | ACP and SDK | both show the tree |
| 6 | Output hooks | hooks see every output |
| 7 | Docs, full check, manual pass | ready for review |
| 8 | After the PR is open: follow-up comments | |

Phase 4 is one phase because either half alone draws children twice or not at all.

## Acceptance criteria and tests

| AC | Criterion | Test |
|---|---|---|
| 1 | No provider request contains a nested call's id or record, live or after a resume | recording provider, before and after a restore |
| 2 | The text of a batch is byte-identical, including cancel, late partial output, deadline, over-limit and nested-batch cases | the model-facing tests in `makima-lua/tests/tools/batch.rs`, with the same expected text. The tests that wait for batch's own buffer wait for a signal from the stubbed tool, `refuse_call` is stubbed like `call_tool`, and a deadline case is added |
| 3 | Every run of a dispatched call ends exactly once: success, parse error, denial, hook refusal, abort, cancel, dropped task, panic, parent ended | lifecycle table in `tool_dispatch/tests.rs`, run for a model call and a nested one, plus a Luau test that collects a dropped `call_tool` |
| 4 | A call that runs again on resume shows once, with the output and children of its last run | suspend, and cancel while restarting, each with a finished child, then resume. Once with a rerun that runs, once with one that is refused before it starts, and once with new input, where the call does not run again and shows the interruption |
| 5 | Killing makima during a batch keeps the children that had ended. After a resume they show open under the batch, at their own depth, and the rest show as interrupted. The batch shows the error the model is told, even if it had ended | write the journal with a call at depth 2, drop the session, reopen. Once with the batch still running, once with it ended before its turn was, and once with `MAKIMA_CONTINUE_ALL_AGENTS=0` |
| 6 | A provider that repeats ids, within a message, across turns, after a rewind, after a compaction and after an id that an older version saved, gets a unique id for each new call, whatever order it announces them in. Each row shows its own output and children, and each result reaches the provider under the id of its call | streaming test with a scripted provider, including announcements in another order, a call that is never announced and an id that arrives late or empty, and a TUI load test |
| 7 | A nested call and a `Plugin` call cannot load MCP tools, take a claim or move to the background | table over origins |
| 8 | After a batch moves to the background, its children keep updating, an open prompt is withdrawn, a later `read` runs, and a later call that needs a prompt is refused without showing one. A moved model call and `permission_prompt` follow the same rule. A rewind to a later message and a stream retry leave the batch running and updating | dispatch test over model, nested and MCP calls, a Lua test for `permission_prompt`, and a TUI test |
| 9 | An agent spawned by a tool call can spawn and show agents of its own after that call ended | `for_template` test in `agent_handles` |
| 10 | A subagent spawned inside a batch opens from its row and shows its usage there | TUI test with the real plugins |
| 11 | A batch of a passing, a failing and a refused call shows three chips with their own status, live, after a resume, and in a subagent's chat. An empty batch and a denied one show their error | TUI test with the real plugin |
| 12 | A copy of `batch` registered under another name behaves the same, loop detection included | load the bundled source under a second name |
| 13 | A collapsed script of 1,000 calls builds no child segments, keeps every record, and saves no more input and output than the setting allows | panel test and journal test |
| 14 | Wrapping, selection, copy, click, search, theme change and arriving children work for nested rows, and for instruction rows as they did | panel tests, with a resize while scrolled inside a batch, and a search match in a step that is not open |
| 15 | A transcript of 100,000 rows scrolls to its last row, and AC 14 holds there | the existing scroll, copy and anchor tests, repeated past 65,535 |
| 16 | ACP announces each nested call before any update to it, with its parent, live and on `session/load`. A background call ends, and an earlier edit shows its diff | exact message sequence from a real batch |
| 17 | The SDK sends one `tool_call` sequence per call. The existing messages do not change | exact message sequence, compared with one from before |
| 18 | A nested permission request names its call and carries its input, in ACP and the SDK, from the root agent and from a subagent | frontend parity test |
| 19 | An output hook runs for `read`, `edit`, `skill` and `batch`. Text it removes from a tool's output is not in the model's text, that call's record, or the restored view. `{ text = ... }` alone is a valid answer, and instructions and images survive it | hook table over output shapes, with one and two layers. A layer that returns nothing, inside and around one that redacts, for input and output |
| 20 | A value that an input hook injects is not saved, in the input, the summary or a header | journal test |
| 21 | A session from before this change opens, with its batches as text and its other outputs as before | fixture |
| 22 | One function sends each lifecycle event. Rust names `batch` only in `names.rs`, the default tool list in `makima-config` and the docs generator | cases in `src/architecture_tests.rs` |

Display tests in `batch.rs` move to the panel tests where the behavior still exists, and are deleted otherwise. The manual pass repeats the demo calls from this branch's review in a real terminal, and one batch in an ACP editor.

## Review strategy

Review in phase order, one commit range at a time. Phases 1, 2 and 6 stand alone. Phase 3 deserves the most care: check `settle` against the lock rules, dropped calls, calls that run twice, each row of the consumer table, and each caller of the removed `to_tool_context`. In phase 4, compare `batch` before and after for anything besides display that was removed.

## Documentation

- `site/docs`: hooks, ACP, headless (`tool_call`), agent work (what a session keeps), configuration (`max_nested_output_bytes`), autocmds (`parent_id`, `background`).
- `just gen-docs` for the Lua API.
- `AGENTS.md`: `CallScope` as the model of every call, and the three principles above.
- A copy of this plan in `.agents/makima-plans/159-nested-tool-calls.md`, once plan mode ends.

## Follow-up comments

Once the PR exists, the drafts are matched to what was built, given its link, and shown to the operator. They are posted after approval.

**On #159:**

> #PR makes every tool call one type, whoever makes it. A call has an identity, an origin, one lifecycle and a saved record. The TUI, ACP and SDK each draw the tree their own way, and `batch` no longer draws its children. This covers the structure around a call, and not its content: a tool body is still a `SharedBuf` of styled lines.
>
> The next step is the body. `plugins/lib/makima/tool_view.lua` and the tools built on it, about 15 plugins, cut, highlight, number and expand their output in Lua, and hand over the painted lines.
>
> **Proposed change.** A tool returns content blocks: text, code with a language and first line number, markdown, diff, and a list of matches. A block says which end to keep when it is cut. The frontend wraps, cuts, highlights and expands it. `ToolOutput` already has some of these shapes (`Diff`, `ReadCode`, `GrepResult`), which the TUI draws natively.
>
> **What it allows.** ACP and a desktop client can show code and diffs with native controls. A block can be redrawn from saved data, so the `restore` functions, the re-bake after a theme change, the replay of clicks and the cache of warm handles can be deleted. Expansion becomes state of the frontend.
>
> **Open questions.**
> - How a running tool updates a block. `bash` appends lines, and `task` replaces a short list.
> - Which tools need more than blocks. `question` lays out its answers itself, and `edit` has a diff view in Lua next to the native one.
> - Whether a plugin can still paint lines, as a fallback for content that no block fits.
> - What a session saved with today's `state` shows.

**On #405:**

> #PR adds a top-level `tool_call` message to SDK mode, for every call, including those that `batch` and `code_execution` make. It follows the rules in this issue: registered tool names, the tool's own input and output, makima ids, and the id of the parent call. It is sent next to the existing messages, which this issue can then remove. File locations are missing, and wait for the declared properties of #402. Permission requests from nested calls now carry their id and input.

## Out of scope

- Content blocks for tool bodies (#159), and merging the snapshot events, which that change deletes.
- Reconnecting a client to a running session (#120), and calls reported by external agents (#371).
- The rest of the SDK protocol (#405), and the other places where the host names a tool (#402).
- Copying calls on `--fork-session`, which copies no outputs.
- A model call that is announced and then dropped by a stream retry. It is never dispatched, so it has no scope, and the TUI clears its row.

## Risks

- **`settle` is reached from drops, cancels and results at once.** It is the center of the design. The order and the locks are fixed above, and the lifecycle table covers each path.
- **A provider that repeats ids and also keeps the conversation on its server** would get a result under an id it does not know. `claude_agent` does keep one, and rejects a result under another id, but its ids come from Anthropic and are not expected to repeat. `responses` sends its whole input each time, so a new id is safe there. The suffix is added only on a repeat, so providers with unique ids are not affected.
- **Older builds cannot open a session that a new build has written to.** They refuse it, and do not damage it.
- **Strict SDK clients may reject an unknown `tool_call` type.** #405 breaks them in any case.
- **Editors may show nested calls flat.** No client is confirmed to nest by `_meta`, and a long script could add many entries. The ACP crate can bound that alone.
- **Autocmds fire for more calls.** Plugins that count calls have to check `parent_id`. Only `task` does so among the bundled ones.
- **Edits inside a batch** get the native diff view in place of a Lua text view, like edits outside one.
- **Size.** Phases 1, 2 and 6 can become their own PRs without changing the rest.
