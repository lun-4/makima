# Agent system

The agent runtime uses a per-session journal, durable agent identities, resident actors, and a per-outer-session manager. See the [Lua API reference](../site/docs/content/lua-api/_index.md) and [plugin guide](../site/docs/content/plugins/_index.md) for the public contract.

## Vocabulary

- Outer session: one session runtime with a journal, an agent manager, and one rooted agent graph.
- Agent: one durable graph node with an `AgentId`, history, configuration, and lifecycle. An open node can have a resident actor or remain dormant.
- Root agent: the graph node with no parent. It uses the same actor implementation as descendants.
- Turn: one accepted model/tool run, identified by a `TurnId` and ending in one `TurnOutcome`.
- Actor: the per-agent scheduler and state owner.
- Manager: the per-outer-session graph, factory, authority, task, and cross-agent concurrency owner.
- Subagent and task: product-facing names for descendant agents. They are not separate core runtime types.
- Correlation id: a frontend or protocol value such as a headless cancel key or provider tool-use id. It is not agent identity or authority. The bundled task plugin uses the durable agent id as its task id.

## Architecture

```text
Frontend (TUI, print, SDK or ACP)
    |
SessionHandle
    +-- SessionJournal -> read-only projection
    +-- AgentManagerHandle -> rooted agent graph
            +-- AgentActorHandle (one per resident agent)
                    +-- HeadlessBackend -> Agent::run(...) -> TurnOutcome
```

The layers deliberately own different state:

| Layer | Owns | Must not own |
|---|---|---|
| `Agent::run` | One model/tool run, invocation-local usage and model-turn count, terminal outcome emission | The persistent queue, graph topology, or frontend lifecycle |
| `AgentActorHandle` | One agent's stable identity, history, FIFO scheduling, active cancellation, tickets, outcomes, cumulative usage | Parent-child topology, graph limits, or a second copy of frontend state |
| `AgentManagerHandle` | One outer session's rooted graph, actor factory, runner tasks, topology, spawn authority, global active-turn limit, subtree lifecycle | A second per-agent queue, history, or outcome store |
| `SessionJournal` | Session records and the shared read projection | Actor scheduling or mutable conversation history |
| `HeadlessBackend` | Provider, model, tool and prompt preparation and execution | Frontend presentation or graph authority |
| Frontends | Input and presentation, including tabs or protocol correlation | Session records or a second scheduler |

`makima-agent` owns the session pipeline and the shared `HeadlessBackend`. `FrontendServices` lets `makima-lua` bind the root and observe events without adding a dependency from `makima-agent` to Lua or the TUI. `FrontendProfile` controls question handling, interactive reauthentication, tool output limits, input hold after failure, excluded tools, owned or shared MCP, and setup error reporting. The shared backend resolves the compaction model for all frontends.

## Turn lifecycle

`AgentId` and `TurnId` are nominal wrappers around `MakimaId`. They use the same compact UUIDv7/base58 representation but cannot be interchanged by the Rust type system.

Every accepted turn ends in exactly one variant of `TurnOutcome`:

- `Completed`: usage, model-turn count, and `DoneReason`
- `Failed`: usage, model-turn count, and a durable `TurnFailure`
- `Cancelled`: usage, model-turn count, and `TurnCancellationReason`

`TurnFailure` snapshots provider/runtime errors into a stable public taxonomy, preserving a full diagnostic, user-facing message, and retryability. Cancellation is not failure and is not successful completion.

`Agent::run` is the low-level terminalization boundary. It resets invocation-local accounting, runs the provider/tool loop, determines one outcome, makes one `AgentEvent::TurnOutcome` delivery attempt, and returns the same outcome. A failed event send does not change the result and is not retried.

This is producer-side exactly-once terminalization, not durable exactly-once event delivery. The returned or actor-retained outcome is authoritative; an event sink is presentation transport.

Standalone controls and compaction are not turns. They have no `TurnId`, create no retained outcome, and use control-specific events such as `ControlComplete`, `ControlError`, or `CompactionDone`.

## Configuration ownership

Managed actors own the committed `EffectiveAgentConfig`. Typed changes and admissions share one FIFO; materialized work runs through the separate execution queue. Preparation runs outside actor locks, and completion checks the reserved entry identity before committing or enqueueing work. Active execution does not wait for later configuration preparation.

Every frontend, the coordinator and Lua commit a config change through one `config_change::ConfigChangeTicket`. Reserving takes the durable mutation (for a root, the session option lease) and then the FIFO slot, both synchronously, so changes hold the lease in dispatch order. A change that meets a held lease or idle guard joins a per-actor wait queue and takes its slot once the holder lets go, so waiting changes keep dispatch order too; it fails only when the target closes or the change is rejected. A model a change switches to is re-resolved against discovery when the change commits, under the actor's state lock, so discovery that lands while the change is in flight still reaches it. Every frontend fills one `orchestration::ModelCatalog` through `ModelCatalog::discover`. Each provider's batch merges into the catalog at once; its refresh then commits rediscovered metadata to the agents of every attached orchestration, reading their committed configs only after the provider's metadata is written (so a change in flight is caught by either side), and republishes their sessions' model values when the catalog grew. Print waits up to `ACTIVE_DISCOVERY_BOUND` for its own provider's batch before the first turn. A coordinator option that needs no actor change (yolo, plugin options) takes the same queue place through `config_change::reserve_in_turn`, so it waits rather than failing busy. Every try of a waiting change checks that its session is still open, because nobody can wait for the lease of a closed one. A coordinator that ends, also by a panic, unregisters its session and closes its queue before it empties it, so every operation sent to it is answered and gives the lease back. Errors are a typed `ConfigChangeError`; `is_busy()` means an idle guard or the lease refused a change, which only plugin option replacement across sessions still reports.

Every mode name goes through one `modes::resolve`, against the registry the Lua host owns (`EventHandle::mode_registry`), and every frontend and Lua commit a mode with `ConfigChangeTicket::commit_mode`. `plan` keeps the current plan file or allocates one under the state directory. A mode is durable config committed once, like any other change: headless frontends admit turns without a mode of their own.

An actor commit publishes its identity, generation, and full configuration to frontend projections. Provider slots and coordinator reads do not supply managed execution settings. Configuration commits append per-agent `Config` records without replacing history. The user-visible behaviour is described in [Modes: Configuration changes](../site/docs/content/modes/_index.md#configuration-changes).

### Session state audit

| State | Authority and restoration |
|---|---|
| Agent identity, ancestry, lifecycle, spawn specification and usage | Ordered agent revisions. Reservations, resident actors and runner tasks are rebuilt. |
| Transcripts and observations | `Msg` records with stable message and agent IDs. Compactions and forks are separate records. |
| Tool calls and posts | `Call` and `Post` records. Posts refer to messages by ID. Older sessions have `Out` records, with just the output of a call. |
| Turn admissions, outcomes and deliveries | Journal records. Recovery continues unfinished turns by default. Terminal delivery records prevent duplicate observations after restart and compaction. |
| Background calls and their undelivered results | Journal records. Recovery marks a call without a result as interrupted. Its agent receives the result or the notice in its next turn, but neither starts one. |
| Queued compact requests | `CompactQueued` and `CompactSettled` records. Recovery queues unsettled requests again in queue order with continued turns, or settles them when continuation is off. A completed compaction settles its request in the same commit as its `Compaction` record, whether it ran alone or was pulled into a running turn, so it never runs twice. A request whose compaction did not complete is settled when its run or turn ends, unless the agent is suspending; after a crash before then, it runs again. A compaction rolled back after settling its request is queued again when the agent is suspending. Cancelling or removing a request settles it under the same lock that removes it, so a later suspension cannot keep it. Two windows are accepted limits. A compaction already taken off the queue and cancelled by the user is settled only when its run ends, so quitting before then keeps it and it runs once more after restart. A compaction rolled back while suspending writes the rollback and the requeue separately, so a crash between the two writes loses that one request. |
| Model, thinking, effective fast setting, workflow, cwd and resolved mode | Per-agent `Config` records. Provider instances, model capabilities, runtime generations and caches are rebuilt. The spawn ceiling remains separate from mutable mode configuration. |
| Deferred fast intent | A model-pinned internal Config option. Discovery consumes the intent with the committed setting change. |
| Plugin options | All current values belong to Config history. Resume applies values whose current definitions declare persistence. |
| Permission grants and explicit YOLO intent | Session-scoped `Rules` records. Invocation-only YOLO, config/project/plugin rules and cwd-derived boundary checks are rebuilt. Allow-once answers and pending prompts are discarded. |
| Plan path, written status, approved content and staged implementation selection | The session-scoped `plan/state` slot records per-agent entries. Legacy metadata migrates into this slot. Approval that clears context creates an implementation session with a durable parent link. |
| Title, drafts and billed usage | Journal records and the shared projection. Every chat has its own draft: a `Draft` record names the agent. A record without an agent ID comes from a build with one draft for all chats, and replaces the draft that was written last. Draft attachments and pending compaction requests are not retained. |
| Held input and pending `!` results | Journal state retains input holds and shell preambles per agent. See [Messages and turns](#shared-ordinary-message-submission). |
| Provider sessions, MCP transports, running tool calls and session locks | Rebuilt or interrupted. No live resource handle is deserialized. |
| Plugin registrations, callbacks, timers and VM tables | Rebuilt when plugins load. `makima.state` stores registered, versioned JSON values in agent or session scope. VM tables, callbacks, timers and registrations are not stored. |
| Focus, panels, scroll position and expanded rows | Transient UI state, except the existing persisted tool presentation state. Input history retains its separate storage. |

Runtime configuration epochs and provider metadata are not independent durable settings. A restored actor receives its resolved mode definition with the configuration before admission. Saved mode snapshots do not consult changed or removed registry definitions. If the saved mode cannot be restored, recovery warns and falls back to read-only without automatically continuing the root.

### Durable publication

Prepared configuration and history changes reserve an actor operation and a journal revision. `CheckpointPublication` is the claim that orders cancellation against journal installation. `LuaCtx::publication_claim` also checks plugin generation and invocation authority. Invalidation before the claim leaves the operation uncommitted. After the claim, dropping the waiter does not cancel publication. The save path installs the prepared records in the journal before acknowledging the write. An I/O error leaves installed records pending for retry.

## Session journal and recovery

`SessionJournal` owns session facts and orders their records in one sequence. The actor owns mutable conversation history. The journal retains the records that rebuild it and the latest values of other session state. `SessionJournal::projection()` returns an `Arc<SessionJournalSnapshot>` shared by readers. It includes committed transcripts, including those of dormant agents, before the writer flushes. Readers keep a projection while the journal commits the next one, so the lists in it that grow with the session are persistent (`JournalRecords`, `ContextEvents`, `SavedCalls`): a save shares the earlier records with the projections in use and copies only the nodes it changes and the path to them.

Each fact has one write path. The journal derives the title from the first root user text while the title is still the default and records explicit renames. It folds usage once and projects live session cost. Shared tool dispatch records each [tool call](#tool-calls) when it starts and when it ends. Posts refer to the target agent's last committed message; `StoredPost.agent` identifies the target, with no agent ID for root posts. The journal also records draft changes, input holds, and shell preambles.

### Session writer

One `SessionWriter` in `makima-agent` serves each open saved session. The journal submits typed records to it. Frontends never append session records directly. The writer assigns sequence numbers in arrival order, appends batches to `sessions/<id>.jsonl`, and fsyncs once per batch. Turn completion, rewind, configuration changes, and spawns wait for durability. Streaming and presentation updates can enqueue without waiting. The writer holds no state mutex during I/O. Failed writes retain records for retry and return errors to waiting callers. See [Session storage](../site/docs/content/agent-work/_index.md#session-storage) for the TUI warning.

Every store has the same limit for a record, `MAX_RECORD_BYTES`, so a session saved on the host can be read through a storage server. It counts the record as a message to the server carries it, with the escapes of the JSON around it. Images have a smaller budget inside it, `IMAGE_BYTES_PER_CALL`. A call that does not arrive within its timeout is sent again forever, and keeps every later record from being saved. Images can shrink for a slow link, where a text would be lost. The writer saves less of a record that is over either (`session/writer/oversize.rs`): it cuts the longest texts, or both files of a diff, leaves a note with their size, and then shrinks the images. When a record holds only small texts, whole tool outputs and tool inputs give way. A record is never dropped, since a later one can name its ids: a fork whose target is missing makes the session unreadable. Every tool call keeps its result, and what a provider signed stays as it is. Only the saved record changes, so the running session keeps the originals until a restart.

The writer fits a record before it sends it, so no store of today refuses one as too large. Should one do it, a plain append still goes on: the writer splits a call of several records, and halves a record that is refused alone. This covers plain appends only. A refused fork, recovery or agent revision fails alone, and its caller gets the error. A refused first publication of a session ends the writer, and so does a record with nothing left to cut.

Compaction and rewind leave prior records intact. The reader ignores a torn final line, which the writer truncates before appending. Opening a v2 log migrates it to v3 once and archives the original. There is no downgrade path. The v3 header starts with an empty feature set. Unknown versions, unsupported features, and complete records with unsupported schemas fail loading. A new kind of record needs no feature gate, because a build that does not know it refuses to load the session and changes nothing. The PR that adds it says that older builds cannot open such sessions. A named feature is required for a change that older builds would read without noticing.

### Opening and continuing a session

TUI, SDK, ACP, and print use `makima_agent::session::{open, prepare}`. `prepare` builds a private runtime with one manager and root. For saved sessions, it claims the lease, loads under that lease, and selects the model. That load is the one that counts. Whoever needs the working directory or the model of a stored session earlier reads them with `Session::load_header`, which keeps no history and cannot be written or handed over. It does not notice a log that cannot be read. Two callers must know that before the open: ACP, which closes the live session first when the client loads it again, and `makima -l`, which enters the directory of a session that moved with `/cd`. They call `Session::check`, which decodes the log page by page and keeps none of it. It needs a full load only for a log that a page alone cannot answer for, such as a rewind to a message of an earlier page. `--fork-session` loads its source in full and without a lease. An explicit model wins. Otherwise it uses the saved model if available and allowed, or warns and uses the startup model. Print uses an in-memory journal.

A session the store does not have is not saved before `SessionJournalSnapshot::has_content` holds. Until then its lease is held but its journal keeps the records, and the writer publishes the session with the first ones it gets. `/reload` hands such a tab over as its journal snapshot. ACP remembers the ids it gave to clients (`makima_storage::client_sessions`), so `session/load` answers with an empty session for one that was never prompted, and still with an error for an id that is unknown or deleted. SDK mode has no such list: `-c` fails for a session that was never prompted, and `--session-id` starts it.

`PreparedSession::publish` installs the prepared state and returns a `SessionHandle`. `SessionHandle::activate` releases recovered runners after the frontend installs its routing and presentation. The TUI uses the phases separately for tab replacement. `reuse` transfers saved session resources for same-session replacement, and `close` shuts down the runtime.

Loading a long session and drawing it again frees far more memory than the session keeps, and glibc does not give that back by itself. `SessionHandle::release_load_memory` does it once per opened session, off the calling thread, and only for a session of at least `memory::LONG_SESSION_BYTES`. The frontend decides when. SDK and ACP call it once the session is active. The TUI waits until Lua has drawn all old tool calls (`App::restoring`) and the results have been taken from the event queue. If a restore never ends, the memory stays as it was.

Recovery rebuilds runtime providers, tools, permissions, and authority from current registrations and saved state. It continues unfinished turns with their recorded turn IDs, including child turns and parents waiting on them. It requests a cut-off streaming reply again, but not a reply that was saved (see [Answers saved before a restart](#answers-saved-before-a-restart)). It reissues only in-flight tool calls marked resumable and inserts an interruption result for the rest. `MAKIMA_CONTINUE_ALL_AGENTS=0` records unfinished turns as `Interrupted` instead. Messages that had joined such a turn of the main agent and that it had not taken are admitted again in the same commit, as input held for the user. Those of a subagent are not: its parent hears that the turn failed and can send its message again. See [Restart](../site/docs/content/agent-work/_index.md#restart) for the user-visible notice and tool result.

Child result and delivery records key by `(AgentId, TurnId)`. Recovery reconstructs pending deliveries but does not deliver a consumed or withdrawn result again. This is independent of best-effort presentation events.

Background calls use `StateChange::BackgroundCall` records, keyed by `CallScope::key`, because providers repeat their call ids. `moved` is in the same log line as the receipt, and `delivered` in the same line as the result message, so a crash cannot separate them. `finished` holds the output and how the call ended. `dropped` means that the agent closed first. The first `finished` record counts, and the reducer ignores a record for a call it does not know. Recovery adds a `finished` record with the status `interrupted` for each call that has none. It drops the calls of closed agents and of agents that are not restorable.

A restored call result never starts a turn or reactivates an agent, so that opening a session runs nothing because of it. `ActorState::delivery_wakes` skips it, while child reports wake their parent as before. The first turn of the root after a restart adds a note that lists the open descendants that hold a restored result. It is built from the journal at that moment, and a process-wide set of session ids keeps it from repeating when the same process opens the session again. It leaves out agents with an unfinished turn, which see their results in that turn.

`/reload-context` can run from any agent. It reloads the session's recorded context and journals it on the root. Children retain the system prompt resolved at spawn.

### The request prefix

Each actor keeps the system prompt and tools of its first request in a `PrefixSlot` (`agent/prefix.rs`), which its turns and idle assembly share, and `Agent::assemble_request_inputs` sends them while the prefix holds. The live bindings, provider, model and options still come from the current setup. The caller gives the agent two `PromptFrame`s: the values its system prompt was built from, and those values now (a root agent keeps recorded instructions and hints, see `PromptContext::observed`). Before each request `Agent::settle_prefix` records a new prefix at a rebuild point (no prefix yet, another provider, a compaction, `/reload-context`), and lands one `MessageKind::SystemNote` with each value that the prefix and the notes in the history do not hold. A note carries the digests of its values (`ObservationSource::Frame`), so what the model was told is read from the history, and a rewind that drops a note drops what it told. The turn's first note lands in `take_input`, before the user's message. A resend adds none. The prefix is journaled as the context record `makima/request-prefix` of the agent, once for each distinct content. An actor opened from a saved session starts without one. The prefix records the tools before the mode filters them. Tools that it names and the agent lost, or that the mode leaves out, are refused before the pre-tool-call hook (`ToolContext::withheld_tools`). Only the root hears that its tools changed, since `/reload-context` rebuilds only its prefix.

### Answers saved before a restart

A final reply is saved at once. The result of its turn follows only after the steps that can still extend the turn: joined messages, the check for required output, and the wait for reporting children, which can take many minutes. A turn that a restart stops in between goes on with these steps. `History::saved_answer` finds the reply, the result takes its text from there, and no request goes out unless one of the steps needs one. The compaction that a long reply calls for waits for that request too, and so do the errors of the setup and the preparation of the provider. A subagent that cannot be reactivated fails its turn, and the failure carries the saved answer.

Nothing in a saved reply says why it ended or which turn it belongs to. A message at the end of a history counts as the answer of the turn that continues under three rules:

- A reply that the turn goes on from, because the token limit cut it off or because it was empty after tool calls, is saved in one record with the prompt for the next request (`History::push_unfinished_reply`).
- The reply must be newer than the turn. The oldest `TurnInput` record of the turn names the message before its input. A turn that a child report started has added nothing until it takes the report, and the reply at the end is then from an earlier turn.
- The last request must have held every message but the reply (`ConversationState::sent`). An MCP prompt can end with an assistant message, which looks like a reply but was never asked for.

One case passes all three rules without being an answer: an MCP prompt that is a single assistant message, sent right after a turn that failed once its request was out, when makima stops before the request of the prompt goes out. The history looks the same as after a resend. The prompt then ends its turn as its own answer. Text that a user typed cannot get there, because it is a user message.

Makima versions before these rules wrote the cut-off reply and its prompt as two records, one right after the other. If such a version died between the two, its reply counts as the answer. This is the cheap mistake: the user sees a reply that breaks off and can send a message or `/resend`, while the other choice would repeat every finished answer in older files.

Recovery reactivates parents before their children. A dormant child has no ticket, so `join_children` first waits until recovery has reactivated each reporting child with an unfinished turn or has failed that turn. A turn that only holds input for the user does not count. Recovery never fails it, so a parent would wait forever for a child that cannot come back.

### Legacy import identity

Decision: retain v2 import ambiguity markers and presentation fallbacks where duplicate transcript keys or conflicting historical metadata prevent unique identity resolution. Generated durable IDs identify imported records but do not resolve those conflicts. Ambiguous links remain unavailable across saves and merges. Remove historical lookup paths only where unique durable-ID resolution supersedes them.

### History epochs

History epochs are opaque identities with an order within one history namespace. Their numeric values are not portable identifiers. Import remints every distinct saved epoch into a fresh local epoch while preserving order, equality, and references from histories and compactions. Independent imported namespaces must not be merged by comparing their raw epoch numbers.

### Rewind

`AgentRef::begin_rewind` acquires the selected agent's idle guard. Any idle agent can be rewound. The guard prevents new work from starting on that agent while the picker is open. Dropping the guard without committing makes no log change. Selecting a prompt appends a `Fork` with a stable context target and a stored note, then installs the rebuilt conversation for that agent. The picker returns the selected prompt to the selected agent's draft and drops that agent's pending messages. The fork does not change other agents, files, non-conversation state, or child-report delivery dispositions.

Context replay applies the agent's `Msg`, `Compaction`, and `Fork` records in log order. A fork selects the context prefix ending at its target, then adds its note. An earlier branch or pre-compaction context remains selectable because the log retains those events. For the same reason the note counts as content (`SessionJournalSnapshot::has_content`), so a session rewound to its first prompt is kept and offered for resume like any other.

`ContextEvents` also lists the records of each agent on their own, so a replay reads no others. What runs for every agent, as when a session opens, must not walk the whole log each time, or the cost is agents times messages.

Clear-context plan approval creates a separate implementation session with a durable `ParentLink`. The root picker can follow that link as a separate navigation action. It suspends the implementation session and opens the planning session without appending a fork to either log.

### Resend

`SubmitWhen::Resend { turn }` admits a turn that sends the last request of `turn` again under the current configuration. Every `TurnOutcome` names its last request with `request_end`, the ID of the last message that request carried. Message IDs are unique, survive a restart, and leave the active history on a rewind or compaction. The request can therefore be repeated exactly while its last message is in the active history and no later turn has started. A turn that stopped between requests names the request it would have sent next, so a resend never drops input the turn accepted. The same goes for a tool round that finished before the turn was cancelled. A round that the cancel cut short is dropped, and plugin notes from `makima.session.notify` that arrived during it stay in the mailbox for the next turn with a message.

After a restart the request comes from the last stored turn result. A turn that the restart ended without continuing it has no `request_end`, so there is nothing to resend until the next turn. A dormant agent offers its request too, and the TUI wakes it first.

A resend saves the remaining transcript in one record. When its text alone is over the limit of a record, the [session writer](#session-writer) would cut messages that are already saved whole, so the run refuses the resend before its request. Images do not count, as the writer shrinks them.

The run cuts the history, not the admission. It does so once the model is prepared, and at first only in memory (`History::rewind_to`). The journal and the published history keep the old answer until the first message of the new attempt is added. That message, the cut, and the end of the journaled turn input are then saved in one commit, whose `Compaction` record keeps the IDs of the remaining messages. A compaction that runs before the request waits for the same commit.

Until that commit, `History::restore_replaced` takes the cut back. A request that fails, with or without part of an answer, therefore leaves the old answer in the context, and the resend can be tried again. A cancelled request is an attempt of its own: what it streamed and the cancel marker take the place of the old answer. A turn that a crash or a quit interrupts still has its input with the marker (`AgentInput::resend`), so it repeats the same request when it continues.

Both the cut and its return start a new provider conversation, as a rewind does. `AgentEvent::HistoryRewound` carries the history that a frontend then shows in the chat.

## The actor

The actor API is exported from `makima-agent::actor` and re-exported from `makima-agent`.

### Main types

- `AgentActorHandle`: cloneable handle to one persistent actor.
- `ActorBackend`: object-safe async contract implemented by the shared backend.
- `TurnContext`: stable identity, cancellation, correlation, interrupt source, and optional managed-turn capability for one execution.
- `TurnTicket`: exact waiter allocated when an explicit turn is admitted.
- `ActorSnapshot`: lifecycle, run status, queue projection, latest outcome, and cumulative usage.
- `ActorLifecycle`: `Open`, `Closed`, or `Shutdown`.
- `ActorStatus`: `Idle` or `Running(TurnId)`.
- `BackendResult`: distinguishes a real entered run, setup failure, and non-turn control results.

### Explicit turn admission

```rust
let ticket = actor.submit(input, event_sender, correlation, SubmitWhen::Queue.into())?;
let turn_id = ticket.turn_id();
let outcome = ticket.wait().await;
```

`SubmitWhen::Queue` allocates a `TurnId` and ticket immediately, then places the work at the back of the actor's single FIFO. Admission and permanent closure linearize under the actor state lock. Every successful explicit admission is terminalized even when it is removed, cleared, cancelled before execution, or drained by close/shutdown.

Outcomes remain queryable with `outcome(turn_id)`. `wait_outcome(turn_id)` either observes the retained result or waits on the already-registered ticket without a lookup/finalization race. A late waiter returns the retained result.

The actor returns to `Idle` before publishing the retained outcome and resolving its ticket. Therefore completion of a ticket means the actor is immediately reusable.

### Shared ordinary-message submission

TUI input, child input, Lua `Agent:send` with `when = "join"`, and print, SDK, and ACP prompts use shared submit semantics. An ordinary message starts work or joins compatible work whose instruction admission remains open. The call returns the `TurnTicket` covering that message. Several submissions can share one turn. Each pending message has its own stable `SubmissionId` for queue projection, consumption, and removal. A message can be removed until the runner takes its turn. Configuration changes committed before the message stay, and the output of `!` commands the message had taken waits for the next user submission again. SDK and ACP register protocol correlation before the event pump can deliver events for the submission.

The actor orders submissions with configuration, working-directory changes, controls, and explicit turns. Those operations prevent later messages from joining earlier work across the operation. Every backend consumes pending inputs before an eligible model request, preserving separate messages, images, preambles, and presentation metadata. Admission and finish share actor-state synchronization so an input joins the open turn or receives a new ticket. When a turn fails, the messages that wait for its next request go to the history, so that the next request of the agent carries them.

A continuation, the turn that [child reports or background results](#background-calls) start, is open to messages like any other turn. Once a message has joined, it takes every report and does not end while one waits, because the sender gets the result of this turn and that has to include whatever the message set off. Whether it also waits for children that still run depends on the completion policy, as in any turn. If all its reports are withdrawn before it starts, it runs only when a message has joined it. A local cancel keeps a continuation that has not started, but drops the messages the user added to it. A message of another agent stays, since that agent has a ticket for the turn.

A continuation has no event sender of its own before it runs, and neither has a turn that a plugin starts or one that goes on after a restart. If such a turn ends without running, `retire_and_publish` sends its outcome through the sender of the session when a message has joined it, because whoever sent the message waits for an answer. Without a message, a cancel before the start sends nothing, because SDK mode would turn the outcome into a `result` that no message asked for. A preparation that fails always sends its failure (`fail_admission`), so that the user sees it.

`SubmitWhen::After` starts a turn only when the actor is idle, right after the turn it names. `/goal` starts its follow-ups with it, and Lua sends with `after_turn` use it too. The turn is open to messages from its admission on, like any turn that a message started. It keeps the plugin as its origin, also when the prompt of the plugin is removed from the queue and a joined message moves up. When a restart with continuation off ends such a turn of the main agent before it started, the message that moved up is held for the user, like those behind it. `TurnInput::promoted` tells it from the prompt of the plugin.

`SubmitWhen::Queue` queues a distinct turn, which messages do not join, and so does `SubmitWhen::Idle`. A message can join a resend once the runner has taken it. `SubmitWhen::Idle`, `SubmitWhen::After`, and [`SubmitWhen::Resend`](#resend) reject a busy actor. Compact requests and history edits use the FIFO but never become turns.

If the profile enables input hold and user input is pending after a failed turn or compaction, the actor records `StateChange::InputHold`. Held input does not continue on wake or recovery. The next accepted user submission releases the hold and queues a separate turn behind the held work. Cancellation can discard held input. `AgentRef::run_shell` runs in the selected agent's working directory. The `!` form records a `StateChange::Preamble` for that agent's next accepted user submission. Previously held turns and mailbox wakes do not consume it. `!!` records no preamble.

`CompletionPolicy::Independent` lets the main agent finish while children run. `CompletionPolicy::JoinReportingChildren` makes non-main agents wait for reporting children before completing. A turn that an input hold keeps back does not count, since it does not start by itself. If a message releases it after the parent has ended its turn, its report arrives as a late one. Both policies use the same submission mechanism. See [Agent work](../site/docs/content/agent-work/_index.md) for user-visible queue, cancellation, and late-report behavior.

### Backend contract

`ActorBackend` has two methods:

- `run_turn`: execute an admitted turn against actor-owned history.
- `run_compact`: compact history with no turn identity.

A turn backend returns `BackendResult::EnteredRun(outcome)` only after `Agent::run` has already attempted terminal event delivery. The actor retains that outcome but must not emit it again. A failed terminal journal flush turns that outcome into a failure that keeps the turn's usage and cost. If setup fails before entering `Agent::run`, the backend reports `SetupFailed`, optionally with its specific failure; the actor synthesizes and delivers the sole failed outcome, and the turn has no history.

The `AgentInput` is moved exactly once from queue to backend. It is intentionally not cloned to paper over ownership or lifetime problems.

### Cancellation and closure

Actor operations have different semantics:

| Operation | Effect | Actor reusable? |
|---|---|---|
| `cancel_turn(turn_id)` | Cancels one queued, active, or pop/install-gap turn | Yes |
| `cancel_existing()` / `cancel_all()` | Atomically cuts active and currently queued work | Yes |
| `cancel_correlation(...)` | Cancels work admitted under a correlation key (headless cancel requests) and supports precancellation | Yes |
| `remove` / `clear` | Removes queued work; explicit admissions terminalize as cancelled | Yes |
| `close()` | Rejects admission, cancels active work as `Closed`, drains queue, exits runner | No |
| `shutdown()` | Rejects admission, cancels active work as `Shutdown`, drains queue, exits runner | No |

The reusable cancellation cut spans active removal and queue draining under the actor state/queue linearization. Work admitted after the cut survives. The first installed terminal lifecycle and cancellation reason wins; repeated close/shutdown calls are no-ops.

Ordinary completion, failure, and user cancellation do not close an actor.

### Tool calls

A tool call is one thing, whoever makes it: the model, a `batch`, or a `code_execution` script. Every dispatched call has a `CallScope`:

```
CallScope  batch             origin: Model
|-- CallScope  bash          origin: Nested
`-- CallScope  my_script     origin: Nested
    `-- CallScope  read      origin: Nested
```

- **Identity.** An id is unique in the session. A model call keeps the id of the provider, unless the session has it already, and then gets a suffix (`call_0-2`). Events, records, history, hooks and frontends all use this id.
- **Name.** A tool has one name, whatever the call wrote. `resolve` in `tool_dispatch.rs` turns a written name into the tool, and gives an MCP tool the name it is offered under, `server__tool`. Slots, the agent hook, mode lists, the bindings of the turn, the repeat check and the history of the model use this name. Permission rules, the denylist and the events of a call use the `server.tool` that `resolve` found with it. A plugin tool or a host tool called `server__tool` hides the MCP tool under both names.
- **Origin.** `Model`, `Nested`, or `Plugin` for a call that a plugin makes with no call around it. Loading MCP tools, tool claims and a move to the background need `Model`. A `Plugin` call is not saved, and shows only what needs an answer.
- **Feed.** `CallFeed` holds what there is to see of a call, and is the only sender of its events. A client that joins late gets the last event of each kind for every call that runs (`SessionEventPump::join`) and keeps them in `RunningCalls`. The rest is in the journal.
- **End.** `CallScope::settle` is the only way to an outcome. The first outcome of a run wins. It also decides who the result answers: the turn, the agent (from the background), or the call that made this one. A call settles the ones it made that are still open. `CallScope::end` only cancels, for code that holds the actor's lock, which `settle` takes. A call that ends before its output hook saw the result takes the body that its tool drew with it, since that can show what the hook would have taken out. The tool that made a call gets all of its text. The record and the events get it cut to the output limits of the model, with the size of the whole text as the annotation.
- **Cancel.** A cancelled tool hands back what it did until then, and the output hooks get `CANCELLED_FILTER_MAX` from the cancel to filter that. All calls that a cancel reached share the time, because their tokens hold one instant (`CancelToken::cancelled_at`). The turn waits for it as it waits for the tool, since the next request needs the results. A hook runs under a token of its own, `CallScope::output_hooks`, so that the cancel does not end what it waits for. That token fires when the time is over. `CallScope::end_now` fires it earlier, when the user cancels again, stops the thread or rewinds, when the worker opens a session in place of this one or closes it, when the caller of a nested call is gone, and when the actor closes or shuts down. The output is then held back, and an output that is being saved is cut without a file. The limit runs on the executor of the host, as a nested call is dispatched on the Lua thread, which a hook that loops holds up. The watchdog then ends the loop. A hook that waits for something at that moment may go on, so that it leaves nothing half done, but its answer does not count, and a chain that has not started does not start. All output hooks that a cancel ends share one grace of the watchdog, which counts from the end of their time (`TaskCell::shares_grace`). One that loops after it has a tick or two left, so that many of them do not add up. While Lua code holds the thread for a whole grace, the watchdog also kills the jobs of cancelled calls, which cannot do it themselves. It spares the jobs of a call that ended well, and those that a call starts after its cancel to clean up.
- **Record.** `SessionRecord::Call` opens and ends a call. Opening an id again replaces the call and all it made, because it runs again. A call that was opened, never ended and does not run is shown as interrupted. Input and summary are those from before the input hooks, so a value that a hook injects is not saved. The record of a nested call waits up to 100 ms for others (`SessionWriter::append_by`), because each write costs several pages of the database. Any other request to the writer, such as the end of the outermost call, a drain or a settle, takes the waiting ones along.

A tool that calls other tools declares `children` in `register_tool`. With `"result"`, the calls are what it has to show. With `"steps"`, they are how it got there. The host never asks for the name of the tool.

Each frontend draws the tree in its own way. The TUI indents the calls under the one that made them, and folds steps into a line. ACP names the parent in `_meta`, and SDK mode in `parent_id`.

### Background calls

The actor of the agent that makes a tool call holds the call while it runs. Ctrl+B, `ctx:background()` and an expired deadline move the call off its turn through `CallScope::move_home`. The turn then continues with a receipt, and the call keeps its own cancel trigger.

The result of a moved call enters the delivery queue that also holds child reports. Scheduling, batching and wakes are therefore the same for both. An active turn takes waiting deliveries before its next request, in the order they arrived. A continuation, which is the turn that waiting deliveries start, takes only the child reports it started for. It also takes the results that arrive while it runs, but not one that waits behind a later report. It ends without waiting for deliveries that are left, and they start the next turn. None of these limits apply once a message has joined it. The limits on waiting child reports do not apply to results, and results do not count towards them.

`AgentManagerHandle::wait_finished` waits like `wait_settled` and also for every background call, including those of temporary agents, which `wait_settled` does not list. `--print`, and SDK mode and ACP after their input closes, use it, so that a result and the turn it starts are reported before Makima exits. `wait_settled` keeps ignoring the calls, because SDK `/new` uses it and a call such as a development server never ends.

A turn ends without waiting for the agent's background calls. `TurnTicket::seal` copies the calls that still run into `TurnResult::background_calls`, so a child report and the Lua turn result both list them. The truncated preview of a report keeps the first few entries.

A registered call shares the work reservation of its turn. The agent stays active until the result is delivered, so a capacity limit cannot prevent the turn that the result starts. Closing the agent cancels its calls and discards their results. Shutting its actor down, when the session is suspended or the agent is detached, first records each call as interrupted and then cancels it. The cancel keeps a call that never ends from delaying the suspend until its timeout. `SessionMailbox` carries only `makima.session.notify` messages for the root.

A call can end before its receipt is saved, because the receipt waits for the other calls of the same reply. `AgentCall` then keeps the result until `save_receipts` has written the receipt. The result never precedes its receipt in the history or in the log.

## The manager and graph

`AgentManagerHandle` owns one graph for one outer session. It is the production factory for that root and all descendants created from managed Lua tool execution or trusted plugin handlers.

The graph stores each node's:

- `AgentId`
- optional parent
- immutable root id and depth
- child ids
- durable lifecycle and current graph lifecycle
- residency, incarnation reservation, actor handle and runner task
- metadata: display label and spawning tool-use id

Durable lifecycle is `Open`, `Closed`, or `Retired`. Explicit close and `task_despawn` record `Closed`; `Agent:retire` and `/task-retire` retire eligible accessible quiescent leaf identities and release retained capacity. Runtime teardown, detachment, and process shutdown release resident resources without changing an open durable lifecycle.

Graph lifecycle describes runtime state: `Reserved`, `Dormant`, `Live`, `Closing`, `Closed`, `Retired`, or `Removed`. `Removed` is defined but is not assigned by the manager. Residency is separate: `Dormant`, `Activating`, or `Resident`. Closed and retired records remain inspectable. Ordinary turn completion does not close the durable agent.

### Residency and reactivation

Recovery rebuilds open child records as dormant nodes. Reactivation reserves one incarnation, prepares the backend outside the graph lock, then revalidates the reservation before installing it. Concurrent callers share the activation result. Retired, closed, stale, or unrestorable records cannot reactivate. Tools rebind by recorded name against current handlers; missing handlers or providers fail before admission. The immutable spawn mode ceiling still limits later configuration.

A resident idle actor remains allocated during normal execution. The active-work limits do not count idle resident actors. The retained-identity limit bounds open and closed records; automatic idle actor eviction remains deferred. Detachment revokes the old incarnation and drains owned tool completions before releasing resident resources. Cleanup must not make the node appear reusable while detachment remains pending.

### Construction APIs

```rust
let manager = AgentManagerHandle::new(limits)?;
let root = manager.create_root(initial_messages, mirror, backend).await?;

// Only from a currently active managed turn:
let child = manager.spawn_child(&current, metadata, initial_messages, mirror, backend).await?;
```

`create_root` succeeds once; frontends use `create_root_deferred_with_config` so the root factory can run after the manager exists. `spawn_child` requires `CurrentManagedTurn`, a manager-issued capability for a specific active `(AgentId, TurnId)` and manager generation/nonce. `spawn_child_trusted_with_config` is the host-only path for trusted plugin handlers; it validates a live parent reference instead and must not be exposed as tool authority. The manager reserves topology and capacity under its graph lock, runs the caller's factory without that lock, then commits or rolls back. Returned factory errors and panics restore the reservation and capacity.

No graph lock may be held across an await, actor call, backend call, or factory call that can re-enter agent execution.

### Inspection and handles

- `limits()` and `generation()` expose manager metadata.
- `root_id()` and `root()` return the committed/reserved root.
- `lookup(id)` and `list()` return `AgentRef`s.
- `node(id)` returns one `AgentNodeSnapshot`.
- `snapshot()` returns all nodes sorted deterministically by depth and id.
- `actor(id)` returns the actor only for a live resident node; reactivation is a separate prepared operation.
- `AgentRef` bundles manager provenance with an id and provides `id`, `actor`, `snapshot`, `cancel`, and `close_subtree`.

`AgentNodeSnapshot` and graph ids describe state. They do not grant delegated spawn or wait authority.

### Limits

The manager enforces these per-outer-session limits:

| Configuration key | Default | Meaning |
|---|---:|---|
| `agent.max_concurrent_agent_turns` | 16 | Managed turns executing across the graph |
| `agent.max_agent_depth` | 4 | Maximum child-edge depth; root depth is 0 |
| `agent.max_children_per_agent` | 16 | Direct children with outstanding work |
| `agent.max_active_agents` | 64 | Agents with outstanding work, including the root when active |
| `agent.max_retained_agents` | 1024 | Non-retired durable identities; imported legacy agents are exempt |

Every value must be at least one. The work ledger reserves active-agent and direct-child capacity atomically at admission and retains it through queued, running, background-call, delivery, and cleanup work. Reporting descendant work also retains capacity for its reporting ancestors. Idle resident and dormant agents consume neither limit. Retired identities release retained capacity. `max_live_agents` is an input alias for `max_active_agents`; new configuration uses the latter name. The manager's `max_concurrent_agent_turns` limiter is the only cross-agent turn limit. When every permit is in use, a freed one goes to the waiting agent with the lowest depth, and among agents of one depth to the one that waited longest. A running turn is never interrupted for it. One temporary agent that no turn started runs beside the permits, so `/btw` answers while every one is taken. Any further one waits for a permit like other agents.

### Managed turn authority

A manager-created actor receives an internal managed-admission hook. Before its backend executes, the runner obtains global capacity and activates a unique guard. The resulting `CurrentManagedTurn` carries:

- manager identity/generation
- current `AgentId`
- current `TurnId`
- an unforgeable active-turn nonce
- the turn's permit lease

Clones carry a restricted token, not the unique activation guard. Validation checks the manager and the still-active exact turn. A token retained after the turn ends becomes unusable. Agent ids, parent links, TUI focus, task ids, and tool-use ids are never bearer authority.

This context propagates through `AgentParams` and `ToolContext` into the Lua invocation scope. `makima.agent.spawn(ctx, ...)` requires the invocation's current managed authority to exactly match the supplied `ctx`; stale, context-free, or wrong-manager attempts fail before child creation. A managed child receives its own context when it later executes, so it can create a grandchild subject to limits.

### Cross-agent concurrency and child waits

The manager semaphore counts managed turns actively executing across the whole graph, not actors or queued work. Per-agent FIFO still belongs to each actor.

A parent that blocks on its own descendant must not consume the last permit and deadlock that child. `TurnPermitLease` therefore supports validated descendant waits:

1. Validate active parent authority, descendant topology, actor identity, and ticket ownership.
2. Register an independently driven watcher for the exact child ticket.
3. Suspend the parent lease. The first suspension releases physical capacity; concurrent child waits share the suspension count.
4. Let the child execute under the freed capacity.
5. When the last suspension ends, require the parent execution poll gate to reacquire capacity.
6. Resume the waiting Lua continuation only after logical ownership is restored.

Production waits use `TurnPermitLease`: Lua `AgentTurn:wait` calls `observe_descendant`, and the reporting-children completion join calls `observe_unheld_descendant`, which also ends when an input hold catches the turn before it starts. A timeout or dropped wait ends the watcher, never the child. Parent cancellation signals its watchers and still reacquires capacity before polling backend cleanup, so cleanup cannot run outside the global limit. Ticket ownership is checked against the actor identity the ticket was issued by, so a child that finishes before the watcher registers is still observed.

A wait without a current managed invocation (a trusted plugin handler) uses an ordinary exact-ticket wait. The child remains subject to manager capacity, but there is no parent permit to yield.

### Graph cancellation and shutdown

| Manager operation | Scope | Permanent? |
|---|---|---|
| `cancel_agent(id)` | Existing work on one actor | No |
| `cancel_subtree(id)` | Existing work on the captured node and descendants | No |
| `close_descendants(id)` | Descendants, not the selected node | Yes |
| `close_subtree(id)` | Selected node and descendants | Yes |
| `shutdown(timeout)` | Entire runtime graph and manager admission | Runtime only; durable open agents remain open |

Reusable subtree cancellation captures a graph revision, then applies one actor cancellation cut outside the graph lock. A child reserved before the graph cut is marked for cancellation when it commits; a child created after the cut survives. Permanent close marks nodes before actor closure so no descendant can commit beneath a closing branch.

`shutdown` stops graph admission, marks nodes closing, signals actor shutdown, and waits up to one caller-provided aggregate deadline. It returns disjoint `ShutdownReport { joined, timed_out }` lists. If work times out, a detached reaper retains manager, limiter, watchers, and runner ownership until cleanup settles.

Dropping ordinary `AgentRef` or actor-handle clones does not cancel work.

## Frontend integration

### TUI

The TUI renders the shared session projection and reads in-flight history and queue state from the actors. It keeps no writable session copy or separate queue. It uses `ActorWorkIdentity` for runtime routing and `run_id` only for presentation and cancellation fences.

Child routing uses durable `AgentId`. The bundled task plugin returns that id as `task_id` and an exact `turn_id` for each admitted turn. Restorable dormant children can reactivate; imported legacy children without a complete spawn specification remain display-only. A message wakes the agent of its chat first, and so does a command or key registered with `wakes_agent`. Once that agent is awake they run on it, also when another chat is in front by then. Tool-use ids remain history correlation. The UI is a flat list of agents, not a graph navigator.

`makima_agent::stop::StopRequest` ends every mode from outside, and `makima_cli::run_until_stopped` is the one end of the process for all of them: the TUIs, print mode, SDK mode, ACP, the daemon, its workers and `makima storage serve`. A thread of its own waits for SIGHUP, SIGINT, SIGTERM, for a terminal that is gone (only where the process draws on it, `Front::Terminal`) and on Linux for a client that no longer reads standard output (`Front::Client`), since the main thread may be in an editor, or a shutdown. The event loop looks for the request on every turn, and a request ends its wait. What the user sent gets the same moment to arrive as on a normal exit, without another frame, and then everything shuts down as always. Print mode, SDK mode and ACP cancel the turn that runs, tell their client (an error result, a `result` for the turn, `cancelled` for the open prompt) without waiting for a client that reads no more, and close their session.

A request waits for that shutdown only while somebody defers it: the UI from its start until its sessions are over, a headless mode once its session is open, a server from its start. During startup no session needs saving, so the process ends at once. While `/reload` loads the new plugins the tabs still have the old ones, so that is a normal exit too, and `InProcess::finish` (`src/cmd/host.rs`) gives a session host no time that is not ready yet. The process also ends at once on a second signal, or when the shutdown has not ended within 60 s, which is above the limits for everything that it waits for. After a request the exit code is 128 plus the signal, except for a server that stopped in order and a run whose client left after it got everything.

A worker of the daemon gets no signal of the terminal. SIGHUP, SIGINT or SIGTERM to the worker itself, the end of its stdin and a lost store all have it stop its agents and commands, save and release its session. `makima ukai` watches with the same `StopRequest`; the daemon's workers do not notice it.

The watching thread must be able to end the process whatever the others do. It only makes system calls that do not wait, and uses atomics: no log, no standard output, no lock. A second thread wakes those who wait for the request and writes the log. Before a forced exit the TUI restores its terminal with what it prepared at startup (`makima_ui::terminal::release_on_forced_exit`). When the terminal or the client is gone, its standard descriptors are first led nowhere: `eprintln!` would panic on them, and crossterm would read their end of input for ever.

The TUI coordinates tab replacement and teardown and schedules session lease heartbeats. `ProviderSlot` projects the committed provider for discovery and usage. The replacement runtime stays inactive until the TUI installs the new tab and its routes.

### Lua agent API

`makima.agent.spawn(ctx, opts)` is the only way to create a child agent. It requires an active managed turn or a trusted manager-backed invocation and fails closed otherwise.

- Spawn creates a child through the manager and returns an `Agent` handle.
- `Agent:send` requires `opts.when`: `idle` admits only when no work is active, preparing, or queued; `join` joins compatible work or starts a turn; `queue` admits a distinct queued turn.
- `Agent:resend` sends the last request of the turn it names again. `Agent:status` reports that turn as `resend_turn` while a [resend](#resend) is possible.
- Accepted sends return an exact `AgentTurn`. `Agent:turn(id)` and `Agent:latest_turn()` resolve retained results without following future turns.
- `Agent:close` permanently closes the managed subtree.
- Interactive child cancellation uses reusable actor cancellation and keeps the agent available for later turns.

A descendant's cancellation token is independent of the spawning parent turn. Background children can outlive that parent turn. Structured outcomes and history are stamped for TUI routing, while presentation notifications must not be inserted into provider history.

`makima.async.run` inherits the originating task's exact managed authority, so its worker may act only while that turn remains active. Timer fires intentionally start without registration-time managed authority because they may run after the turn ends.

The bundled task plugin resolves durable task ids through the current manager. Exact-turn waits do not follow later turns, and result retention or session deletion can make an old turn unavailable.

### Frontend roots

Frontends use the manager-owned root and call agent-layer operations. `AgentRef` exposes `submit`, `wake`, `run_shell`, and `begin_rewind`. `SessionCancellation` takes a `CancelScope`, and `AnswerRouter` delivers answers to the registered agent and request. `ResetSeed` defines a fresh session for frontends that support reset. The shared event pump delivers events to the Lua observer and frontend subscribers without recording session facts. SDK and ACP wait for the terminal journal flush before reporting the turn result.

## Known implementation caveats

These are current code observations, not intended invariants:

- `GraphLifecycle::Removed` is defined but is not currently assigned by the manager.
- Manager shutdown uses a bounded 10 ms poll for runner completion before joining or handing ownership to the reaper.

Keep these visible when touching the relevant code. Fixing them should update or remove the caveat and add focused regression coverage.

## Deferred work

The following work is not part of the current implementation contract:

- automatic eviction of idle resident actors
- guest-defined agent presets and complete guest-defined mode bundles
- guest implementations of build and plan workflows
- graph/tree UI, arbitrary-agent focus, and a uniform full promptbox for every focused agent
- removal of the native mode enum and remaining host special cases
- queue coalescing and contextual automode

Live execution resources, pending permission prompts, shell processes, and plugin VM objects do not survive restart. Durable ids and recorded results do not preserve a live invocation or grant authority in a new manager.

## Source map

| Concern | Primary implementation |
|---|---|
| IDs, outcomes, failure taxonomy, events | `makima-agent/src/types.rs` |
| Low-level provider/tool run | `makima-agent/src/agent/run.rs` |
| Actor API and retained state | `makima-agent/src/actor/mod.rs` |
| Queue and interrupt extraction | `makima-agent/src/actor/queue.rs` |
| Actor execution state machine | `makima-agent/src/actor/runner.rs` |
| Tickets and exact waits | `makima-agent/src/actor/tickets.rs` |
| Tool calls of an agent, their move to the background and `task_stop` | `makima-agent/src/actor/calls.rs`, `makima-agent/src/calls/call_scope.rs`, `makima-agent/src/manager/calls.rs` |
| What there is to see of a tool call, and its saved record | `makima-agent/src/calls/call_feed.rs`, `makima-agent/src/calls/call_saver.rs`, `makima-storage/src/calls.rs` |
| Rows, updates and messages of tool calls in the frontends | `makima-ui/src/call_rows.rs`, `makima-acp/src/translate.rs`, `src/sdk_mode/mod.rs` |
| Delivery queue of child reports and background results | `makima-agent/src/actor/delivery.rs` |
| Backend and work types | `makima-agent/src/actor/types.rs` |
| Manager graph and permit machinery | `makima-agent/src/manager/mod.rs` |
| Manager public projections | `makima-agent/src/manager/types.rs` |
| Work capacity and graph transitions | `makima-agent/src/manager/work.rs` |
| Session journal and durable state fold | `makima-agent/src/journal.rs`, `makima-storage/src/session_state.rs` |
| Session pipeline and restart continuation | `makima-agent/src/session/open.rs`, `makima-agent/src/session/recovery.rs` |
| Plugin state and recorded instructions | `makima-agent/src/state.rs`, `makima-lua/src/api/state.rs`, `makima-agent/src/context.rs` |
| Per-agent rewind and plan slots | `makima-agent/src/rewind.rs`, `makima-agent/src/plan_state.rs` |
| Session format | `makima-storage/src/sessions.rs` |
| Append-only writer and save receipts | `makima-agent/src/session/writer.rs`, `makima-agent/src/session/checkpoint.rs` |
| Manager errors | `makima-agent/src/manager/manager_error.rs` |
| TUI session setup and replacement | `makima-ui/src/event_loop.rs` |
| Lua agent backend and API | `makima-lua/src/api/agent.rs`, `makima-lua/src/api/agent/handles/` |
| Lua orchestration, targets and plugin authority | `makima-lua/src/orchestration.rs`, `makima-lua/src/orchestration/targets.rs` |
| Prepared operations and durable commit | `makima-agent/src/actor/prepared.rs`, `makima-agent/src/actor/history_edit.rs` |
| Publication state and session lock guard | `makima-storage/src/checkpoint.rs`, `makima-storage/src/session_lock.rs` |
| Session coordinator | `makima-agent/src/session/coordinator.rs` |
| Shared backend and frontend profiles | `makima-agent/src/headless.rs` |
| Lua turn-scoped authority | `makima-lua/src/runtime/task.rs`, `makima-lua/src/api/util/ctx.rs` |
| Configured graph limits | `makima-config/src/lib.rs` |

For the non-negotiable maintenance rules derived from this design, read [Agent invariants](agent-invariants.md).
