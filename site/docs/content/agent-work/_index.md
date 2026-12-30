+++
title = "Agent work"
weight = 32
[extra]
group = "Concepts"
+++

# Agent work

The main agent and its subagents use the same message queue and input controls. Each agent has its own conversation and working directory. A turn is one execution with a fixed result: completed, failed, or cancelled. Several messages can belong to the same turn.

## Persistence and resume

A saved session retains the main agent and its subagents as a graph. Each agent has a durable ID, distinct from the session ID and its turn IDs. `task_id` is the durable agent ID. History, committed configuration, recorded context, retained turn results, recorded child-report delivery state, and background results that were not delivered survive a restart.

An open agent without a running instance is dormant. Loading a session restores its graph. An agent that was idle stays dormant until it receives work. Missing providers, models, tools, or MCP servers can prevent reactivation. Children that depend on local Lua tool closures cannot reactivate after a restart. Legacy child transcripts remain readable but cannot resume work.

### Restart

When a saved session is reopened after a quit or crash, unfinished turns continue by default, including the root turn and any subagent turns. A queued `/compact` keeps its place in the queue. Messages held after an error stay in the queue until the user sends another message or cancels them. Makima requests a reply again if it was cut off while streaming. A reply that was complete is kept and not requested again: a subagent that had answered and was waiting for its own subagents goes on waiting, and its parent gets the answer. A resumable tool call runs or waits again. For example, `question` asks again and `task_wait` resumes waiting. For other in-flight calls, Makima sends the model this result instead of retrying the call:

> This tool call was interrupted when makima stopped. It may have partly run. Check the current state before retrying, then continue your task.

`MAKIMA_CONTINUE_ALL_AGENTS` defaults to `1`. Set it to `0` to record unfinished turns as `Interrupted` and drop queued compactions instead. This setting does not discard held messages, and it holds the messages that an unfinished turn of the main agent had not taken yet. When turns continue, Makima shows `continuing N interrupted turns (set MAKIMA_CONTINUE_ALL_AGENTS=0 to stop this)`. When background calls were interrupted, the same line says `background calls interrupted: N (their agents are told in their next turn)`. [Background calls](#background-calls) explains what the agents see. A subagent that cannot continue reports the reason to its parent. If the saved root mode cannot be restored, Makima warns, switches to read-only mode, and waits for input instead of resuming the root turn automatically.

Pending child reports keep their delivery state. A report the parent already read is not delivered again. Reading a saved transcript or result does not rerun its turn.

Quitting releases running instances without permanently closing the saved agents. Explicit agent close through `task_despawn` or `Agent:close` remains permanent, but does not retire durable identities. `/task-retire <task_or_agent_id>` separately retires an accessible quiescent leaf agent. Close and retirement preserve saved history and retained results.

Instruction changes on disk do not silently replace the session's recorded context. See [Recorded context](/docs/context/#recorded-context) for `/reload-context`.

### Session storage

A new session is saved as soon as you send its first message. A draft or a mode change alone does not save it, so a tab you never used leaves nothing behind. Things you cannot enter again do save it: the output of a `!` command, a post, a subagent, or state that a plugin keeps.

The session log is append-only. It keeps every saved message, including cut-off branches and the original messages from before compaction, until the session is deleted. Saved TUI, SDK, and ACP sessions also retain tool calls, posts, and usage, including recorded cost.

A tool call is saved when it starts and when it ends, and so is each call that `batch` or `code_execution` makes. Those are written together, at most a tenth of a second later. If Makima stops in between, the calls that ended keep their output, and the others show as `interrupted`. The model never sees the saved calls inside another one, just the text that the outer one returned. A script can make thousands of calls, so [`agent.max_nested_output_bytes`](/docs/configuration/) limits what a session saves of the calls under one call of the model. Past the limit, a call is saved without its input and output.

An older version of Makima refuses to open a session that has such records.

If a write fails, the terminal UI shows an unsaved warning. Makima keeps the records in memory and retries while agents keep working. If any records remain unsaved at quit, Makima warns before exiting. Unsaved records may be lost on exit or crash.

One saved record holds at most 63 MiB, of which 32 MiB can be images. Makima saves larger images in a smaller size. Editing a file of more than about 20 MiB can pass that, because the record of an edit holds the file before and after the change. Makima then saves a note with the size in place of the longest text, or of both versions of the file. The running session keeps everything, so you see the note only after you open the session again.

## Rewind

In the terminal UI, `Esc Esc` opens the rewind picker in any idle agent's chat, including a subagent chat. If the viewed agent is running, `Esc Esc` [cancels its active work](#cancellation) instead. Prompts are listed newest first, with Back to planning session at the end.

- Current context lists user turns in the viewed agent's current conversation. Selecting a prompt rewinds the conversation to just before that prompt and returns the prompt to the input box.
- Rewound lists the viewed agent's prompts outside its current context, including prompts from cut-off branches and from before compaction. Selecting one returns to that branch of the conversation.

Rewinding the main agent to its first prompt leaves its chat without messages, but the session keeps them. It stays in `/sessions` under its title. Open it to send a new prompt, or to go back to a branch under Rewound.

Selecting a prompt appends a fork to the session log and drops the viewed agent's pending messages. A message that waited is back in the input of the client that sent it. Only that agent's conversation and pending input change. Other agents keep their conversations and queues, and any running work continues. Pending child reports remain eligible for delivery. Makima does not redeliver reports the parent has already consumed. Mode, plan, configuration, rules, recorded context, plugin state, and files stay unchanged.

The viewed chat marks the fork and shows a system note with the current mode, a warning that files may differ from the conversation, and a list of existing subagents. The model also receives the note. The [`task_list` tool](/docs/tools/#task_list) can show the current task list later.

After plan approval with clear context, the root picker also offers Back to planning session. This action switches sessions without rewinding either conversation. It suspends the implementation session as a quit would and opens the planning session. Files changed during implementation stay changed. See [Restart](#restart) for what happens when the implementation session is reopened.

## Resend

In the terminal UI, `/resend` or `Alt+R` sends the viewed agent's last model request again, with the model, thinking level and fast mode the agent has now. It adds no message, so the model gets the conversation exactly as that request sent it. It works after a reply you did not like and after one you cancelled. To change the prompt first, use [Rewind](#rewind).

The new answer takes the place of the old one, in the conversation and in the chat. If the provider refuses the request or the answer breaks off with an error, the old answer comes back. If you cancel the resend, the cancelled attempt takes its place. The session log keeps the old answer, and the session cost counts both.

A turn with tool calls sends a request after each round of calls, and a resend repeats only the last request. Calls that finished stay in the conversation and do not run again. If you cancelled while calls were running, that round is dropped and the request before it goes out again. What those calls already changed stays changed.

The agent must be idle with an empty queue, so [held messages](#messages-and-turns) block a resend until you send or cancel them. After the next turn, a rewind or a compaction, the earlier request cannot be sent again. It survives a restart, and a dormant subagent wakes up for it. When you change the model and there is a request to send again, a short notice points to `/resend`. A conversation that is too long for the new model is compacted first.

## Messages and turns

An ordinary message starts work on an idle agent or joins compatible work that still accepts instructions. The agent consumes pending messages in order before its next model request, after the current request and tools finish. Sending a message does not interrupt a request or tool already in progress.

A queued configuration change, working-directory change, control operation, or explicitly queued turn keeps later messages from joining earlier work. Those messages receive a new turn ID. What Makima refreshes by itself does not separate them: a message still joins the running turn after a provider has told more about the current model. Messages and attachments stay separate. Instructions consumed after a turn starts use the `<user-interrupt>` wrapper; its initial input remains an ordinary user message.

Acceptance does not mean the model has received the message. The TUI, the web page and the Android app list pending messages above the input, and say of each whether it goes in at the next step or after this turn. There you can delete it, or take it back into the empty input to edit it, with its images where the client takes images. In the TUI, `/queue` moves to the list, `Enter` deletes and `e` edits. Removing one message does not cancel its turn or other messages in that turn. A message that waits for its own turn, for example after a mode change or behind `/compact`, can be removed until that turn starts. The mode change stays. If it is too late, Makima says so. The output of a `!` command that the removed message would have carried waits for the next message you send; messages already in the queue do not get it. A stale queue selection cannot remove a different message after consumption. Queue limits reject further input without cancelling accepted work.

If a turn fails, messages that had joined it stay in the conversation, and the next request includes them. In the TUI, a failed turn or compaction also holds the agent's queued user messages. They stay visible in the queue. The next message releases them in order and starts a separate turn behind them. Cancelling the agent takes them out of the queue, and [they are in the input again](#cancellation).

## Isolated questions

`/btw` asks a question about the selected agent's conversation. It can run while the agent is busy, and then the question covers the running turn so far. A temporary fork of the agent answers it. The fork sends the same system prompt, tool list and options as the agent's last request, so the provider prompt cache covers the history. Tools are listed but never run: a call is answered with an error and the model is asked again, at most twice. The question skips the message queue and leaves the conversation unchanged. Its cost counts toward the agent and the session, not toward the running turn.

When a request fails and is sent again, the TUI window says why and when, in the same words as the bottom bar. `Esc` closes the window and stops the retries.

## Focused controls

Main and subagent views share input, queue, status, and controls. The breadcrumb in the top bar shows the path from the main agent to the viewed one, and a click on a name opens that agent's chat. Each view keeps its own draft and attachments, so you can look at another agent halfway through a message. The session saves every draft with its images within about a second of typing. An older Makima does not show those images, and drops them once you edit the draft there. One image can have 20 MB, and all images of a message together 80 MB. The input history is shared.

Model, mode, plan, compact, rewind, shell commands, reference expansion, and file completion target the viewed agent. Each new child inherits its parent's working directory. Later directory changes affect only the target agent and take effect in queue order. Commands and pickers keep their original target when the view changes. A closed target returns an error rather than redirecting work to the main agent. Agent restrictions still apply.

Reset and new-session operations remain session-wide. The Lua `makima.session.*` APIs retain session scope.

## Cancellation

UI cancellation stops the viewed agent's current work and removes its ordinary messages already pending when cancellation is accepted. Descendants, siblings, pending child reports, queued configuration and control operations, and later messages survive. If no work is active, cancellation clears only pending ordinary messages. A continuation that has not started yet also survives, with the messages that other agents sent to it. A subagent reports its cancelled turn to its parent, but not your messages that never ran. Those are in the input again, and a notice says so. They are below what you typed since, and the cursor stays where it was. In an empty input the cursor is on a new line behind them, so what you write next does not run into them. That also holds for messages from before a restart of Makima, and for those that you sent from another device that is not connected any more: they come to the input where you cancel. A message from a device that is connected goes back there.

In a [thread of ukai](/docs/ukai/#what-you-wrote-stays), stopping first takes back the messages that still wait, and they are in the input again, in the same place. Those that you sent from another device come back too, on the device where you stop.

Cancelling a managed turn through `ticket:cancel` also closes the child subtrees that turn delegated. UI cancellation does not close those children. Explicit close through `task_despawn` or `agent:close` permanently closes the selected agent and its descendants without retiring their durable identities. Children created by trusted plugin handlers have independent ownership; unrelated turn cancellation does not close them, but explicit close or revoking the plugin does.

## Child reports and completion

The main agent may finish while its children run. A subagent waits for children that report to it before completing, subject to execution limits. It does not wait for messages that a child [holds](#messages-and-turns), since they start only when another message releases them. If that happens after it has completed, their report arrives as a late one. This completion rule does not change how it accepts messages.

A subagent spawned with an `output_schema` must end each turn with a valid structured report. Consuming new instructions invalidates earlier reports and captured results, so only a fresh report satisfies completion. Child observations do not invalidate reports.

Child reports are internal observations, not user instructions. An active parent receives them after outstanding tool results and before its next eligible model request. Queued work can consume pending reports at that boundary. When no earlier queued work remains, an idle parent receives a bounded batch in a new turn, called a continuation. The runtime does not start a separate turn for every report in that batch.

Late reports can resume an idle or locally cancelled parent. A continuation has a new turn ID and result. It can report that result once to its own parent. Earlier completed or cancelled results stay unchanged. Reports travel only from child to parent, and an acknowledged report does not start another continuation. A message you send during a continuation joins it, as it would join any other turn.

A failed continuation keeps reports it has not consumed, without retrying automatically. Explicit work or a newly completed child turn can trigger recovery. Cancellation also preserves pending reports and allows a later continuation. Recorded pending reports survive a restart with their delivery state.

## Background calls

A running tool call can move to the background. The user moves it with `Ctrl+B`. The `bash` tool moves its own call with `background = true`, or at its timeout when [`background_on_timeout`](/docs/configuration/) is on. The turn continues with a receipt, and the result arrives later as a message to the agent that made the call. The result of a subagent's call does not go to its parent. A call that waits for a permission at that moment fails, also one inside a `batch` that moves, and its prompt goes away.

A busy agent receives the result before its next model request. An idle agent receives it in a new turn, in the TUI, SDK mode and ACP. `--print`, SDK mode and ACP wait for background calls before they exit, up to a limit, as [Headless](/docs/headless/#waiting-for-background-calls) describes. Results arrive in the order the calls ended. One model request takes up to 8 waiting results and reports, or fewer when they are long. The rest follow with later requests, and no limit discards a result.

Cancelling a turn does not stop the calls it moved to the background. `task_stop` stops one, and its final result still arrives. Closing an agent cancels its background calls and discards their results.

A subagent's turn does not wait for its background calls. The report of that turn lists the calls that still run under `background_calls`, each with its id, tool and summary. The parent then knows that another report follows once a result arrives. An agent with a background call counts as active for the agent limits, and it cannot be retired until the result is delivered.

In a thread of the [ukai daemon](/docs/ukai/#jobs-in-the-background), a background call keeps its worker running while nobody watches.

A background call ends when Makima stops, and Makima does not wait for it when you quit. Once the session is open again, a message waits for the agent that made the call. It says that the call was interrupted and may have partly run. A result that was not delivered before the restart waits in the same way. Opening a session starts no turn for either, so you can look at a session without paying for it. The agent gets the message in its next turn, whatever starts that turn.

A subagent with such a message stays idle until somebody prompts it, and its parent would wait for a report that never comes. The first turn of the main agent after the restart therefore carries a note that lists these subagents and their calls. The note lists each call once, so a later restart names only calls that no note listed yet. A subagent that cannot reactivate after a restart never gets the message, and the note does not list it.

## Task waits

`task_wait` observes one exact turn. Without a `turn_id`, it selects the task's latest turn once, including a continuation started to process child reports. Messages that join that turn extend its work. A wait never follows a later turn. A waiting agent releases its turn capacity so its descendants can run.

An exact wait in the parent's own turn claims the matching pending child report instead of also delivering it automatically. Reading a retained result or reaching an observation timeout does not acknowledge a report. A wait cannot retract a report already committed to model history.

The live runtime retains up to 64 turn tickets per agent. When new turns need room, settled tickets are evicted oldest-first. If all 64 tickets are unresolved, a new turn is rejected without cancelling accepted work; messages can still join an open turn. Saved state retains up to 128 terminal results per agent. Those results can be read after restart without reactivating the agent, even after their live tickets have been evicted. An unavailable result or a missing result artifact returns `turn_result_unavailable`.

A settled wait returns `{ status = "done", result = ..., error = ... }`, with per-turn usage and `duration_ms` in `result`. A timeout returns `{ status = "running" }` and does not cancel work. `timeout = 0` checks without waiting. See [Task tools](/docs/tools/#task_spawn) for parameters and [Plugins](/docs/plugins/#agent-context-and-lifetime) for Lua invocation authority.
