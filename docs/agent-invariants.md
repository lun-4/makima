# Agent invariants

These invariants cover the actor, manager and agent frontends as they are currently implemented. A change to an invariant should update its implementation, regression coverage, and applicable contract documentation.

## Identity and authority

1. `AgentId` and `TurnId` are nominal, distinct types. The bundled task plugin returns the durable `AgentId` as `task_id`; provider tool-use ids, TUI `run_id`, `parent_tool_use_id`, labels, and chat indexes remain correlation or presentation values.
2. One durable agent has at most one resident actor. Its `AgentId` survives restart. Every explicit accepted turn receives one fresh `TurnId`.
3. Graph topology is descriptive, not authority. Knowing an id or parent edge must not grant spawn, wait, cancellation, or ancestor/sibling control.
4. Delegated managed operations require a manager-issued capability for the exact active `(manager generation, AgentId, TurnId, nonce)`.
5. A retained capability becomes invalid as soon as its managed turn guard ends. Lua invocation scope must validate the current task's authority, not creation-time context cached in a handle.
6. TUI routing keys descendants by durable `AgentId`, including dormant restorable children. Tool-use ids may correlate output but may collide. Resolving a task id must still validate current manager provenance and authority.
7. A missing, closed, or foreign target is an error. Never fall back from the executing agent to the focused agent, the root, or a sole headless session. A plugin window, list picker or built-in UI action carries the agent that the calling code runs for, as the introduction of `makima.ui` in the [Lua API reference](../site/docs/content/lua-api/_index.md#makima-ui) defines it. That is a name and grants no authority. The TUI opens it in the tab of that agent, or nowhere once the tab is closed or replaced. Code that runs for no agent uses the tab on screen.

## Turn terminalization

8. Every explicit turn successfully admitted to an actor reaches exactly one retained `TurnOutcome`: completed, failed, or cancelled.
    - The turn's ticket is the one record of whether the turn ran. It is marked in the critical section that emits `ActorEvent::Start`, and `ActorEvent::End` carries the answer.
    - A turn that never ran is not the agent's `latest` turn, and it does not replace work that ran and still waits for its idle report. If only the user sent input to it, the parent gets no report and `latest_ticket` passes over it. While the session stays open, the parent hears of every turn that it or a plugin sent input to.
    - A stored result keeps that fact in its duration: a turn that ran has at least 1 ms, a cancelled wait has 0. A restored or dormant agent therefore names the same `latest` turn and last request as before the restart. Two cases may have run and count as a run there: a failure, since a restart also fails turns that did run, and a restored turn without waiting input.
    - The log says who sent the first message of a turn, not who joined it. After a restart, a joined message counts as one of the parent, so the parent can get a report about a message of the user. A message of the parent that moved up into the user's turn counts as the user's, so the parent gets no report when the user deletes it. A turn of the user that the parent had joined, and that ended before it ran, is passed over as the latest turn. A second `Admitted` record with the new origin would change which turns an input hold keeps waiting.
9. Cancellation is a top-level terminal state, never a successful `DoneReason` or a `TurnFailure`.
10. `Agent::run` determines one authoritative outcome, attempts one terminal event delivery, and returns the same value even if the sink rejects it.
11. The actor must not re-emit `BackendResult::EnteredRun`; `Agent::run` already attempted delivery. The actor only synthesizes terminal delivery for work that never entered the run.
12. Event delivery is not lifecycle truth. Retention and ticket resolution must succeed independently of event-sink availability.
13. Duplicate finalization is inert. It must not change the retained outcome, cumulative usage, latest outcome, waiter result, or public delivery count.
14. Outcome usage and model-turn count are local to one turn. Actor cumulative usage is a separate sum of terminal outcomes.
15. The actor becomes `Idle` before it publishes retention and resolves the ticket. A completed exact wait therefore observes a reusable actor.
16. Ordinary completed, failed, and user-cancelled turns leave the actor and graph node live.
17. `TurnFailure` is the durable error snapshot. Do not reconstruct lifecycle failure from display events or assistant text.

## Admission, waiting, and work kinds

18. Explicit admission allocates and registers the ticket before work can finalize. Exact waits must handle both finalization-before-wait and wait-before-finalization.
19. Removing, clearing, closing, or shutting down must terminalize every affected queued explicit admission and resolve its waiter. Never drop accepted turn work silently.
20. TUI input, child input, Lua `when = "join"` sends, and print, SDK, and ACP prompts use shared submit semantics. Compatible submissions share a turn ticket, also when child reports, background results or a plugin's `SubmitWhen::After` started the turn. Turns from `SubmitWhen::Queue` and `SubmitWhen::Idle` take no messages. A closed admission, an intervening operation, or a cancel that has reached the turn requires a new turn.
21. A pending ordinary message has a stable `SubmissionId` distinct from its `TurnId`. Consumption or removal addresses that submission without changing another message or creating an extra terminal result for a shared turn.
    - The first message of a turn can be removed as long as the turn waits, prepared or not. The runner takes a turn from the queue under the actor state lock and removal checks the queue under the same lock, so either the backend never sees the turn or the removal is refused.
    - The next joined message moves up and keeps the turn's ticket, configuration and preparation. A preparation depends on the MCP prompt of its input at most, and a message with an MCP prompt never shares a turn, so nothing is prepared again. Without a joined message the turn ends as cancelled by the user.
    - A removal is one journal commit. It returns the preambles the message had taken together with the promotion of the next message or the terminal record of the turn. When the journal refuses it, nothing changes.
22. Controls and compaction are not turns. They have no `TurnId`, no managed turn admission, and no retained `TurnOutcome`.
23. `AgentInput` has one ownership transfer from queue to backend. Do not clone input payloads to avoid fixing ownership or lifetime design.
24. Each actor orders configuration and admission through one operation FIFO and executes materialized work through its execution queue. UI queue projections and interrupt extraction must use actor-owned work, not a shadow deque.
25. Settlement publication must linearize with concurrent push so `QueueSettled` cannot race ahead of newly accepted work. The actor checks queue and ticket emptiness under its own lock before emitting the settled identity. It emits each identity once, so an idle event without one means that nothing settled since the last.

## Cancellation and closure

26. Reusable cancellation and permanent closure are different operations.
    - `cancel_turn`, `cancel_existing`, `cancel_agent`, and `cancel_subtree` leave actors/nodes reusable.
    - `close` and `close_subtree` durably reject future work. Runtime `shutdown` rejects admission in that runtime without closing an open durable agent.
27. A reusable actor cancellation is one atomic cut across active work, queued work, and the queue-pop/active-install gap. Work admitted after the cut survives.
28. A reusable graph cancellation captures one graph cut. Reserved descendants before the cut are cancelled when committed; descendants created after it survive.
29. Permanent graph closure marks topology closing before invoking actor closure, preventing a child factory from committing beneath the closed branch.
30. The first cancellation reason or permanent actor lifecycle wins. Later close/shutdown/cancel races must not rewrite an outcome already observable or emitted.
    - No output gets past its output hooks, also not after a cancel. They get a short time from the cancel to finish, which all calls of the cut share, and an output that is not filtered by then is held back. That time ends at once when the agent closes or shuts down, and in a client of a worker when the user cancels again, stops the thread, rewinds or leaves the session. In SDK mode and ACP a further cancel does not end it, just the time itself or the end of the session does. After that, hooks that loop can hold the Lua thread for one grace of the watchdog, which all of them share, and for a tick or two more each.
    - The cancel of a turn by the user is saved at the cut, and not when the turn has wound down, so that a crash in between does not bring the turn back. It is the ordinary `Turn` record. The one that the turn writes at its end replaces it, as the reducer keeps the latest of a turn. Three cases are left out. A Stop of a whole thread is on record with its hold already, and the `Turn` record would drop what joined the turn. A turn that has not taken its input yet would lose it. A subagent has a parent that must hear of the end, and that report is saved only with the final result, so a subagent whose turn the user cancelled can go on with it after a crash.
31. Close and shutdown are idempotent, reject later admission, cancel active work, terminalize queued explicit turns, and wake the runner.
32. Child closure never closes ancestors or siblings. Dropping ordinary handles never cancels work.
33. A descendant's runtime cancellation is independent of the parent turn. A background child may outlive the turn that spawned it.
34. Interactive child cancellation is reusable. `task_despawn`, `Agent:close`, and subtree close durably close the subtree. `/task-retire` and `Agent:retire` retire eligible accessible quiescent leaf identities and release retained capacity. Outer-session teardown and shutdown stop execution without recording durable closure.
    - A tool call moved to the background belongs to the agent that made it. Its result enters the delivery queue of that agent only, and no limit refuses it. Cancelling the turn does not stop the call. Closing the owner cancels the call and discards its result. Suspending the session or detaching the owner records the call as interrupted and then cancels it.

## Manager graph and factories

35. Each outer session (TUI, print, SDK or ACP) owns exactly one manager and exactly one root. Every managed descendant, including grandchildren, is created through that manager.
36. The manager owns topology, runner tasks, wait watchers, limits, and global turn permits. It must not duplicate actor queue, history, lifecycle scheduling, tickets, or outcome storage.
37. Root depth is zero. Parent, root, and depth relationships are immutable after reservation.
38. Work admission reserves active-agent and direct-child capacity atomically. Queued, executing, background-call, delivery, and cleanup work retain capacity until settlement. Idle resident and dormant actors consume neither active-work limit; non-retired identities consume retained capacity except imported legacy records.
39. Actor/backend factories run outside the graph lock. Returned errors, panics, concurrent closure, and failed commit all roll reservations back exactly once.
40. The graph lock may enclose synchronous actor state operations such as cut capture. Drop it before applying a cut, awaiting, invoking a factory or backend, joining a task, or re-entering tool dispatch.
41. Durable agent records retain topology, spawn specification, lifecycle, usage, and identity across restart. Runtime residency and incarnation reservations are separate. Reactivation installs at most one resident actor and must reject a stale reservation or closed, retired, or unrestorable record.
    - `ResidentInitialization::finish_with` acquires the activation-completion read guard before graph validation. Once the attempt is marked finishing, manager-owned work retains that guard through publication and activation commit or rollback, even if the initiating waiter is dropped. Fallible host registration precedes this work.
    - Shutdown and detach acquire activation completion before journal publication. When these guards overlap the graph lock, the order is activation completion, journal publication, graph. No path may await activation completion or journal publication while holding the graph lock. The journal publication lock is distinct from its state mutex.
    - Shutdown waits for finishing activation. Detach defers cleanup when the completion guard is unavailable and never blocks a destructor. Close refuses an affected finishing subtree with `BusySubtree` before mutating it.
42. Root and descendant construction must not fall back to direct `AgentActorHandle::spawn`. Direct construction is allowed only in tests.

## Managed concurrency and descendant waits

43. `max_concurrent_agent_turns` limits executing managed turns across one graph. It does not count live agents or merely queued turns. One temporary agent that no turn started, such as the fork that answers `/btw`, may execute beside these permits. Further ones take a permit, so a plugin cannot run many past the limit. An agent that a turn started always takes a permit.
44. Per-agent serialization stays in the actor. The manager limiter orders only turns that wait for a permit, by agent depth and then by arrival, and must not become a second scheduler.
45. Managed permit acquisition happens after actor active cancellation is installed and before backend execution. Cancellation while waiting for capacity must settle without entering the backend.
46. While unsuspended, every opaque backend poll holds physical permit ownership for the entire poll. Capacity must not be released from underneath cleanup or a concurrent suspension race.
47. A blocking parent wait may yield capacity only after validating active authority, descendant relationship, child actor identity, and ticket ownership.
48. Multiple descendant waits from one parent share a reference-counted suspension. The first releases capacity; only the last retirement requires reacquisition.
49. Suspension guard drop is synchronous and non-blocking. The managed execution poll gate is the only authority that reacquires the permit.
50. A completed child waiter must not resume Lua/model/tool continuation until the parent lease reports ownership restored.
51. Dropping or timing out a wait ends its watcher, never the child.
52. A wait without a current managed invocation uses an ordinary exact-ticket wait and yields no parent permit.
53. Parent cancellation signals all registered watchers but does not bypass the global limit for backend cleanup.
54. Abnormal managed-execution drop closes lease registration, signals watchers, releases physical capacity, and revokes authority without creating an ownership cycle.
55. Manager shutdown owns and eventually joins or reaps actor runners and wait watchers. Shutdown waits for finishing activation before starting its timeout budget. The timeout bounds publication-guard acquisition and runner drain after activation completes, not the full shutdown call. A stuck protected initialization can therefore delay shutdown indefinitely. Once that wait completes, a timeout transfers remaining cleanup to the reaper rather than leaking tasks. `ShutdownReport` describes node joins at return; it is not a guarantee that retained cleanup has finished. Reaping requires a running executor and cannot guarantee completion after process exit. Frontend forced-exit deadlines remain best-effort and may interrupt cleanup; only the published journal prefix is recoverable.

## History, events, and persistence

56. The actor exclusively owns mutable conversation history. Optional `SharedMessages` is a mirror, not a competing owner.
57. Restored history is sanitized and published synchronously before an actor handle escapes.
58. Presentation-only failure/notification text must not be inserted into provider history as model output.
59. Structured child outcomes and history must retain the live child's `AgentId`; stale presentation filtering must not discard later events from a reusable child.
60. Terminal child deduplication keys by `(AgentId, TurnId)`, not a task id alone. Reusing a child must allow later distinct turns through.
61. `ActorWorkIdentity` carries runtime identity through admission, events and settlement. A frontend `run_id` is presentation only and must not become runtime identity, topology, or authorization.
62. Agents use only the manager's per-outer-session concurrency limit. Do not add a second process-wide turn semaphore.
63. `makima.async.run` inherits only the originating turn's managed authority. Timer fires intentionally inherit none and must fail closed for managed operations.
64. The Lua Agent API and the task plugin may adapt actor state, result text, capture values, and cumulative usage, but they must not become a second lifecycle source.
65. Durable configuration and history edits follow [durable publication](agent-system.md#durable-publication): invalidation before the claim prevents installation. Save acknowledgement follows journal installation and the requested durability receipt.
66. SDK and ACP send a turn's terminal result only after its terminal journal flush settles. Print publishes through the same path into a writer that saves nothing: its root model, mode and cwd changes apply, and nothing reaches disk.

## Current scope boundary

67. Actor config covers model, prompt, tools, permissions, modes, and request options. Do not add a second writable copy of those values in a frontend or coordinator; read them from the actor.
68. Active invocations, live resources, and pending permission prompts do not survive restart. Recovery continues unfinished root and child turns by default. A turn whose final reply is saved does not ask for it again, does not fail for what only a request needs, and still waits for its reporting children. This includes dormant ones that recovery still has to bring back or fail, but not dormant ones that only hold input for the user. A reply that its turn goes on from is saved in one record with the prompt that follows it, so a reply at the end of a saved history is the last one of its turn. An assistant message there can also come from an MCP prompt; see [Answers saved before a restart](agent-system.md#answers-saved-before-a-restart). Recovery retries only in-flight tools marked resumable; other calls get the restart interruption result. A background call without a saved result gets an interruption notice. Neither that notice nor an undelivered background result starts a turn. `MAKIMA_CONTINUE_ALL_AGENTS=0` records unfinished turns as `Interrupted`. Messages that had joined such a turn of the main agent and that it had not taken are admitted again in the same commit, as input held for the user.
69. Do not weaken these current invariants to imitate a future design. Land the future ownership model first, migrate all affected callers, and update these docs with the new verified contract.

## Journal and recovery

70. Agent revisions and state changes share one session journal sequence. Config, rules, context, plugin state, admissions, outcomes, and deliveries must not acquire independent competing orders.
71. Teardown never records Closed or Retired for an open durable agent. Detachment revokes the old incarnation and retains ownership through tool completion and cleanup before making resources reusable.
72. TUI, SDK, ACP, and print use the [shared session pipeline](agent-system.md#opening-and-continuing-a-session) and backend. For saved sessions, the lease protects loading and publication. The pipeline installs the recovered journal before activating the runtime.
73. Delivery deduplication keys by `(AgentId, TurnId)` for child reports and by the call's own key for background results, and records consumed, withdrawn, or dropped disposition durably. Restart and compaction must not redeliver a terminally disposed result from retained state.
74. Plugin state uses registered, versioned JSON slots in explicit agent or session scope. Mutations validate authority and expected revision. Migration changes publish with the same journal transaction before observers run.
75. Session saves write v3; v2 import has no downgrade path. The first v3 release writes an empty header feature set. Unknown versions, unsupported feature names, and complete unsupported record schemas fail closed.
76. History epochs are opaque ordered identities within one namespace. Import remints distinct saved epochs while preserving order, equality, and all retained references. Independent imported namespaces must never be merged by equal raw epoch numbers.

77. One `SessionWriter` per open saved session appends records in sequence order and acknowledges durability after fsync. A new session reaches the store with its first content, never empty. Write failures retain pending records for retry. A plain append of a record too large for the store is saved with a note in place of its longest texts, and does not keep later records from being saved, unless nothing in the record can be cut. A torn final line is discarded before appending again. Compaction and forks cannot rewrite complete message records.
78. Rewind requires the selected agent to be idle. It holds that agent's idle guard and appends a fork with a stable target and a stored note. The fork changes only that agent's conversation and pending input. Other agents are unaffected. Non-conversation state retains its latest revision, and child-report delivery dispositions do not roll back.
    - A [resend](agent-system.md#resend) requires an idle agent too. Its turn drops only what follows the last request, and saves that only together with what takes its place. It never drops accepted input, never reruns a finished tool round, and never adds a message to the request it repeats.

## Frontend boundary

79. Frontends read the shared journal projection and call agent-layer operations. They never write session records or keep a competing session copy. Each session fact has one write path in the agent layer. Event observers do not derive or persist session facts from presentation events.
80. A temporary fork never changes the queue or the conversation history of its source agent. It can start and run alongside the source's active turn.
81. Held input never continues automatically, including during recovery or a mailbox wake. An accepted user submission releases the hold. Cancellation can discard held input. A parent does not wait for a child's held turn, also when the hold arrives during the wait. It still waits for every other turn of that child.
82. The plugin host owns the views that the TUI publishes for plugins. The views hold references to agents, and agents hold event handles of the host, so an event handle only writes to the views. A handle that owned them would keep a session alive after `/reload` dropped its host.
83. What the plugin host keeps of a tool call or another task after its end does not lead to the agent, its turn or its journal. The host keeps the last tool calls so that their output answers clicks, which is longer than a session may live. The state that a plugin's agent keeps for its turns never holds the actor, because the actor holds that state.
84. Nothing that a session, an actor, a task or a shared buffer owns holds a `Lua`, or an mlua `Function`, `Table` or userdata. A session ends on whichever thread drops its last reference, also the UI thread, and the drop of such a value waits for the VM, which a running plugin holds. Hold a `RegistryKey` and a `WeakLua` instead. The drop of a key only notes its id, and the Lua thread frees the values of noted keys each time it wakes. To find offenders, build `makima-lua` with the `error-send` feature of mlua in place of `send`: the compiler then lists every place where a value of the VM can reach another thread.

## Lock order

The order applies to locks held at the same time. A synchronous state mutex must not be held across an await.

- Acquire activation completion before journal publication, and publication before the journal boundary when both are required. Acquire these guards before taking graph, actor, or journal state. History mutations that only need the boundary do not acquire publication while holding the boundary.
- Acquire manager graph state before actor state. Either may acquire journal state. Capture a close cut under the graph lock and apply it after releasing the graph lock. Terminal delivery releases source actor state before looking up the target in the graph. A journal commit builder runs under journal state and must not acquire graph, actor, or session coordinator state.
- `CallScope::settle` takes actor state, and takes it before the suspension guard. It holds no lock of the scope then. Code that holds actor state ends a call with `CallScope::end`, which only cancels, and leaves `settle` to whoever runs the call.
- Catalog publication reserves its journal publication and boundary guards before taking `DIRECTORY`. When both directory and catalog state are needed, acquire `DIRECTORY` first. Catalog decisions then acquire participant option state and journal state in that order. Batch publication acquires journal guards in journal address order. An operation must release the directory and catalog mutexes before awaiting a participant or publication guard.
- An entry of `AgentOrchestration` or an admission of the command runtime may hold the last reference to a session, whose end runs code of all its parts. Take such entries out under the mutex and drop them after it. Lua asks for these targets while it holds the VM, so code under that mutex must not need the VM.
- Journal state may enqueue writer work. The writer releases its status and attached-journal mutexes before changing journal state. It does not hold either mutex during writes, fsync, or receipt waits. The writer registry lock only protects the registry and is released before opening or closing a writer.

A terminal guard keeps the corresponding journal entry staged until delivery has been attempted. Dropping the guard releases it for conversion without acquiring publication or boundary guards, so a preparation waiting on that entry can proceed.

## Verification expectations

Changes in this area should use deterministic channels, barriers, and fake providers. Avoid sleeps and polling in lifecycle/race tests. Test the layer whose invariant changed, and run crate-scoped checks before the project-wide lint, test, formatting, and generated-document checks.
