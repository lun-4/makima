# ukai-core: what it does

One behaviour for the page and the app, checked against `47c464bf2`. Each line has an id, and the scenarios in `ukai-core/scenarios/` name the ids they cover. `120-ukai-core.md` has the interface, `120-ukai-shared-core.md` the study that this began with.

Where clients differ today, the line says how: **W** is the web page, **A** the Android app, **T** the TUI. The TUI is the reference where it does the same thing. **ASK LUNA** marks what is taste, with my choice first. The questions are together at the end.

## Enrolment

- **enrol-1** A code is found anywhere in a text: alone, in an address, in a command.
- **enrol-2** A text without a code says so, and one of an older makima says to update that. *W only keeps the button off.*
- **enrol-3** The key for a code is made once, and stored before the first dial. The same code goes with the same key again, also after a restart: the machine may have let it in without us hearing of it. Nothing counts as enrolled before both sides welcomed each other.
- **enrol-4** Hello, hello, welcome, welcome. This device signs once, with the key that it makes for an enrollment, that it only asks (`client_only`), and its hello carries that. A refusal is shown in the words of the machine.
- **enrol-5** With another version of the peer protocol, the text names the machine and says which side to update. A machine from before version 4 gets nothing but that: it cannot check what the others sign.
- **enrol-6** Once let in, it connects by itself.
- **enrol-7** The directory is carried between machines: the newest entry of each author about each thing. Stored. Also with a machine of another version from 4 on, which is good for nothing else.
- **enrol-8** To forget deletes the key and everything known, and dials nobody.
- **enrol-9** Tabs of a browser are one device. What one tab forgets, the others forget, and none writes the key back. When it becomes another device, they go on as that one. *New.*
- **enrol-10** A browser that a daemon served and that forgets its token ends its login there first, and hangs up once the daemon says that it did. When the daemon is not reached or refuses, a notice that stays says that the login still lets it in there, and how to end it. When the daemon hangs up or does not say so within 10 s, the notice says that it may still. A browser that is logged in and uses a login code names the token that it had, and the daemon ends that login. *New.*

## Link

- **link-1** The machine that worked last is tried first. After 3 seconds, or at once when it fails, the next one is tried beside it. The first that answers is used. *W waits 15 seconds for each in turn.*
- **link-2** The relay and addresses of a code belong to the machine that made it, whichever is tried first. A relay that is not n0's counts for all machines. *W gives the relay to whichever machine worked last, so the first one may not be found again. New.*
- **link-3** Pauses between tries: 250, 500, 1000, 2000, then 3000 ms. They start anew once one worked.
- **link-4** While there is no link, everything stays on screen, with the reason and since when. The time does not start anew with each try.
- **link-5** When the user or the network comes back, a lost link is tried at once. One that looks alive has 4 seconds to answer.
- **link-6** A revoked device says so and never tries again.
- **link-7** All machines that the directory lists are remembered. An empty list does not erase them.
- **link-8** A daemon that refuses this client (`-32001`) ends it as well: only a new login helps.
- **link-9** A line that is no JSON costs only itself. *W loses what came in the same chunk.*
- **link-10** An unknown notice is passed over. An unknown request is refused with `-32601`, so that nobody waits for it.
- **link-11** Opening a thread never has a turn go on that was given up after crashes, whoever opens it. The thread is shown as it is, and goes on with a message. *Changed on 2026-12-27; before, it went on when the user opened it.*

## Lists

- **lists-1** Connected means that machines, projects and threads are all there.
- **lists-2** An event asks for a list again. One about threads asks for the projects too, since their folders may be gone. There is one request for each list at a time, and one more after it if something changed meanwhile. *W asks once for each event.*
- **lists-3** Copies on their way and the warning are forgotten with the connection. The daemon tells again what still holds.
- **lists-4** News are told as `title: body`, or the title alone. Not over the thread that they are about. *T drops those. W and A show them, and A leaves ": " behind an empty body.*
- **lists-5** An error in place of a list changes nothing. *A gives up the whole link. New.*
- **lists-6** To stop or delete a thread goes to its machine. An error is told.
- **lists-7** Once a machine is shut out, a notice says so with its name. An error is told.
- **lists-8** Only the connection with the lists takes pushes. Those of threads and questions say `ignores_pushes` in their hello, since nobody would see a push there. *New.*
- **lists-9** A machine that is connected and cannot be asked anything, because it has another version, is not online. The list says which side to update.

## Start

- **start-1** The daemon says where a message goes and takes the mentions out (`route`). Then the thread starts with exactly that, and opens.
- **start-2** `-32004` is a question about the copy. A yes sends the same again with `confirmed`.
- **start-3** `-32002` offers the other copies. Without any, it is only a reason. *A offers a choice of nothing. New.*
- **start-4** Whatever fails, the text stays, with the reason.
- **start-5** A thread that is not in the list yet is opening for 2 seconds, then it is not there. *W says at once that it is not there.*
- **start-6** What the user writes while the thread starts is not in it. It stays in the form for the next one, and a notice says so.

## Follow

- **follow-1** Ready is the answer to the subscription, not the open stream.
- **follow-2** A replay goes on after a record only if all records up to it are known to be saved. Otherwise it starts over.
- **follow-3** A replay from the start takes the place of what is shown once it is complete. If it breaks off, the user keeps seeing what was there. *W shows an empty thread meanwhile, and half of one after a break. New.*
- **follow-4** After the log was rewritten (another `log_version`), what the journal has now is what is shown.
- **follow-5** A link may break at any point: while opening, in a replay, in a resume, while live. The next try goes on from the same rules.
- **follow-6** A thread on a machine that is off can be opened. It says `desk is offline` and opens once that is back. If the machine is connected and makima on one side is too old for the other, it says which one to update instead. **ASK LUNA (3).** *A does this, W greys it out, T refuses with the reason.*
- **follow-7** When another client closed the session (`unsubscribed`), the thread is opened again. *W looks connected and hears nothing more.*
- **follow-8** A deleted thread says that it is not there.
- **follow-9** If the daemon cannot open it, its reason is shown, and it is tried again.

## Items

- **items-1** Only what a user would see: `display_text` if there is one, nothing of observations and empty texts. Pictures count.
- **items-2** A fork goes back to its target. Without a target the thread is empty.
- **items-3** A compaction leaves a note and keeps what was said. A fork may go to what it kept.
- **items-4** An error that a plugin posts looks like one. *W drops the level.*
- **items-5** The first agent without a parent is the main one.
- **items-6** A call is over with `tool_done`, its result or the end in its `call` record (`out` in older journals), whichever comes first. *W waits for the result, so of several calls all seem to run until the last is done. A does not read `out`, so one that ended while the link was gone seems to run. New for A.*
- **items-6b** A call that went to the background runs until the job ends (`tool_done` that answers the background, or its `background_call` record), live and after a replay alike. Its receipt is not its end. *W and A show it as done once the receipt is there.*
- **items-7** The header is the first of these: from the worker, unless it is only the tool's name; what the agent says in `description`; the first text of the input. *W reads "bash bash": once a finished call is on screen it asks for headers and takes them over the better ones. In the recording the worker answered with the bare name for each of its `bash` calls, so this does not need a worker that lacks the tool, as the study thought.*
- **items-8** A running call shows its last lines. A diff that does not fit asks for a snapshot. *W shows the first 12 lines if there is no buffer.*
- **items-9** A record that cannot be read costs only itself. *W loses the rest of the chunk.*
- **items-10** Messages of old logs without an agent are of the main one. *W loses them.*
- **items-12** A resend writes a `compaction` that begins with ids that are known. What follows the last of them takes the place of what was there, without a note, and a rewind finds the ids where they were. An answer that no message has gives no such record, so the input of a turn says which request it sends again (`resend`). What no message has of the old answers, their text, thoughts, calls and where they were stopped, goes when the first message of the new one is recorded. A resend that fails has none, and all stays.
- **items-11** A lost background job failed.
- **items-14** A running call that draws and prints nothing, as `batch`, lists the calls that it made, each with how it goes. They come from their `call` records. Once it is over, its result is shown. *The makima TUI draws them as rows of their own.*
- **items-13** A call that runs on while the link is gone shows its lines again once that is back. The worker sends its buffer to each new subscription, as it is by then.
- **items-15** A client that [has milestones](../../makima-client/src/view.rs) (the TUIs, not the page and the phone) has a row for what happened to the conversation and nobody said: a turn that the user stopped, going back with what is not undone, a compaction, the result of an agent in the background, a post with its level, a plan that the agent submitted. The answer above a stop is shown without the note about it that is meant for the model, and of an empty answer after which the model was told to go on nothing is shown. For the others a compaction and a post are notes, and they hear nothing of the rest.
- **items-16** A compaction is one row from its beginning to its end, whether its record or its event comes first. One that ran while the link went and has no record once the agent rests is shown as cancelled.
- **items-17** Going back says from which turn. Turns count from the last compaction, as the model knows them.
- **items-18** What an answer used is told with its last call, and all that an agent used with the call that started it. Only where there are milestones.
- **items-19** A plan that the user put away says how it comes back, until it is shown again, or written anew.

## Live text

- **live-1** Shows as it comes, with calls that the model still writes. The record takes its place. It stays until that is there: the worker tells that an answer is complete before it saves it. *A does not show such calls.*
- **live-2** A retry voids text, thoughts and calls of that try. *T does this. W shows "Hello worHello world", with the old calls. A too, without calls.*
- **live-3** The line about the retry goes with the next text. *W keeps it.*
- **live-4** After a lost link the text stays, and `…` on a line of its own marks what was missed. A record that comes with the replay ends both. *W drops the beginning without a sign.*
- **live-5** What an agent wrote stays when it rests or is stopped, also when no message has it: as live text until the record of its turn is there, and then in its place in the conversation, for as long as the thread is open. A turn that failed has its last text in its record, so that is there also after the thread is opened again. *It went at once, and with it the thoughts that a user stops a model for.*
- **live-6** After a stop, events up to the fence of `session/cancelled` count for nothing. *T does this, W and A show them. No recorded late event had text, but the protocol says that whatever is up to the fence may still arrive.*

## Asks

- **asks-1** A permission shows tool and scopes. Each command is by itself, whatever lines it has, and the rest of a long line does not look like the next one. Letters that take no room, turn the order around or control a terminal are written out, as `<U+202E>`. Eight answers: once, this thread, this project, always, no, no with advice, never in this project, never.
- **asks-2** Questions are read whatever their shape. They can be dismissed. A message that the user writes goes with the answers, without the space around it, and not at all when it is blank or the questions were dismissed.
- **asks-3** A refused login waits until the user says that it was renewed.
- **asks-4** Answered elsewhere: the ask goes, and a notice says `answered on laptop`. *W writes it under the thread until the next ask.*
- **asks-5** Withdrawn: it goes without a word.
- **asks-6** Asks stay on screen while the link is gone and can be answered. The answer is given when the worker asks again, also if it was on its way when the link broke. **ASK LUNA (4).** *T does this. W and A take the ask away and ask again.*
- **asks-7** One that did not come again was settled meanwhile. The worker sends asks after the answer to the subscription, so the client sends `session/sync` after it, as T does: with that answer, all asks are there.
- **asks-8** The oldest first. One that comes again keeps its place. *W and A put it last.*
- **asks-9** An ask of another agent names it.
- **asks-10** An ask takes no answer for 450 ms after it came up, nor does the one that takes its place, nor a plan that comes up by itself, at the end of a turn or because the agent submits it (`plan_submit`). The same goes for what was under something else (asks-11) once that is gone, also for the very key that closed it. While the user writes a message, or in a window of a plugin, that begins 2 seconds after the last change of the text, or with the message being sent. The core drops an answer that comes earlier, and what would close such a plan, and `SessionPart::Answers` tells the screen: `early` or `writing`. While it is `writing`, a screen on which the ask or the plan takes the keys of the field shows the field, and says that something waits. While it is `early`, the focus stays where it is. What was there for that long stays open for answers, whatever is written beside it. In the TUIs, the user can put an ask off with Alt+M. Then it hides, and all that is asked after it waits, until the next message is sent or Alt+M comes again (`put_off`, `take_up`), and what was filled in is still there. A terminal does not tell a held key from a new press, so there an Enter also answers nothing for 450 ms after one that came too early, and after what was above the ask went, and it sends nothing for that long after one that answered or closed something above the field, unless the user wrote in between. The tabs of makima do all of this too (`Attention`), and there an ask in another tab comes up when the user goes to that tab. *Each client had its own rule or none.*
- **asks-11** Who gets the keys, the wheel and what is pasted: the first of these that is there. (1) A menu or a search that the user opened, (2) what the core has open but a plan (dialog-1), (3) a list, of the user or of a plugin, (4) a permission, (5) a window of a plugin that has the focus and stands free, (6) a question, (7) any other window that has the focus, (8) a plan, (9) the field. An ask or a plan that does not take answers yet (asks-10) is passed over. What comes first is drawn above the rest, but for a permission. The core knows of 2, 5, 7 and the lists of plugins, and a screen tells it with `cover` when anything lies above what is asked, so asks-10 holds for all of them. In both TUIs, `front` (`makima-ui/src/components/front.rs`) is this list, and in a tab of makima the help and all pickers are in (3). There, a menu goes first and the search is the uppermost of the lists. On the page, a permission and a question are part of the thread and never take the focus, all else lies above it, and a plan waits until nothing else does. The Android app shows no windows.
- **asks-12** Escape in the field stops the agent (`escape`), but not within 450 ms after an ask or a plan came up or went, or after what was above them went: it was meant for that. Nor does it when the last Escape was less than that ago, which had something else to close, or when it is held. The core does the first part, and a screen the second, since only that knows its own menus and notices. The Stop button and Ctrl+C always stop. *One Escape too many ended the turn.*

## Send

- **send-1** The text leaves the field when it is sent. The worker has it with `session/admitted`, and not with the answer, which comes when the turn ends.
- **send-2** A refused message is back in the field with its pictures, and the reason is a notice. *W has the text in a notice that goes after 15 seconds, and loses the pictures.*
- **send-3** A link that breaks before that gives it back with a warning that it may have arrived, unless it had not gone out yet. After that it takes nothing back. Nothing is ever sent again by itself.
- **send-4** Without a worker (opening, lost, no folder) nothing is sent, and the text stays.
- **send-5** What comes back goes before what was written since, with an empty line between. After a stop it goes below (stop-2). **ASK LUNA (1).** *A does this. T and W put it into a notice.* Of a command that was refused, only the pictures come back: the history has its text.
- **send-6** A turn that fails does not give the message back.
- **send-7** Blanks at the ends go. Nothing is no message, but pictures alone are one.
- **send-8** To leave a thread closes its stream once the worker has what was sent. If the link breaks before, it is the draft of that thread, and a notice says so. *W: notice only.*
- **send-9** An app that goes to the background keeps the network until what was sent has arrived, and what the user wanted done (a revocation, a thread stopped or deleted) is done, for 30 seconds at most. After that it is as with a link that breaks. *A let go at once.*
- **send-10** A message that the worker has and the agent does not is kept here until its request is answered. If somebody stops the agent or goes back meanwhile, the answer says `dropped`: the text is in the field again, and a notice says why. If its sender is not there any more, whoever stopped the agent gets it. That is so for each message of the user that never got into the conversation: one that waited for its turn, one that would have gone in with the next step of the running turn, and one whose turn waited for a free place. So a cancelled turn never takes a text with it without a word. A stop of the whole thread throws nothing away: what joined goes into the conversation, and what waits stays held until somebody writes.
- **send-11** A subagent that is dormant is woken before a message or a change of its setup goes to it. If that fails, the message is back in the field.
- **send-12** The text of a message that nobody confirmed yet outlives the client too. If the client ends before that, the next one has it in the field, before what was written since, and says once that it may have arrived. Until then no other tab shows it. A tab that begins in that very moment has it in the field until it hears from the one that sends. Pictures are lost with the client, and the notice says so, also for a message that was pictures alone.

## Pictures

- **image-1** They go before the text.
- **image-2** They come back with their message, from a refusal and from the queue. *W loses them in a refusal. A has none.* The screen asks the core for those, since it has no file for them. If the link breaks while one is taken out of the queue, its pictures are lost, and a notice says so.
- **image-3** PNG, JPEG, GIF and WebP up to 20 MB, 120 MB of base64 in one message, and only for a model with `vision`.
- **image-4** A message waits for pictures that are still read. If one cannot be read, it does not go out.

## Queue and stop

- **queue-1** Listed in the order of the worker, without what is `already_displayed`, with the words of `makima-protocol/src/queue.rs`. A message that the worker's queue has is not listed as on its way too, though the worker confirms it only after that: another row for a moment moves the others under the finger.
- **queue-2** Delete. If it was too late, a notice says so. After a row came or went, the others lie elsewhere, and the second click of a double one would hit another message: for 450 ms `Waiting::is_moving` is set, and a screen with a pointer takes no click on what deletes or edits. Keys name the message that is marked, so they go on.
- **queue-3** Edit takes it back with its pictures, only into an empty field. *A loses the pictures.*
- **queue-4** If the link breaks while something is taken back, it is in the field anyway: twice is better than not at all. *W may lose it.*
- **stop-1** A stop takes the waiting messages of the user out first (not those `by_others`: another agent or a plugin sent them, and they are nothing for the field), then cancels, without waiting for the answers. The worker throws away what waits. **ASK LUNA (5).** *A does this. W and T lose the messages.*
- **stop-2** They come back in the order they waited, below what is in the field, and the caret stays where it was. In a field without text a line break follows them, with the caret behind that; one more that comes later goes there too, as long as the user wrote nothing. One that went in already is part of the conversation and is stopped with its turn, without a word. *A may turn the order around when the link breaks: it goes through a `HashMap`. New.*
- **stop-3** Nothing is stopped without a link, and a notice says so.
- **stop-4** A message whose references are still being replaced was not sent yet. A stop takes it back, behind those that waited. *New.* One that waits for its pictures stays in the field.
- **stop-5** A message that a stop caught in the queue before anybody listed it, or that the worker did not let out of it any more, comes back with the answer to its request, which says `dropped`. What came back out of the queue does not come a second time: while a message is asked for, the answer to that decides, whichever of the two comes first.
- **stop-6** A stop that the worker did not confirm (`session/cancelled`) before the link broke may not have reached it, and a notice says so. What the stop took out of the queue is in the field, with the warning of send-3 for each message that nobody confirmed to be out. A thread that is left waits for the confirmation, for 30 seconds at most.

## The editor of a plugin

- **editor-1** To close it ends it only if nothing is lost. A tap beside it, Escape and its button are the same, and any of them is easily a mistake: with a text that is not saved it stays and asks (`asks_to_discard`). `discard` is the answer, and to go on writing or to save takes the question back. A screen that has the text in a program of its own says `discard`. *W closed it, and the text was gone.*
- **editor-2** Who leaves the thread meanwhile gets the text as a notice that stays (tell-2).
- **editor-3** A program of its own may return before the user wrote anything. What it writes after that (`SaveLate`) goes into the file as well, for as long as the thread is on screen, and a notice says so. The screen hears what came of each such save, also of one whose thread was left meanwhile: only then may it delete the copy that the program wrote into. What the worker does not take, or a lost link kept from it, the screen shows with the place of the copy.

## Notices

- **tell-1** All notices are seen, also those that come at once. A screen with room for one shows them together or one after the other. *T showed only the last one.*
- **tell-2** A notice that has a text which is nowhere else (`is_kept`) stays until the user closes it.

## Drafts, history

- **draft-1** Each agent of a thread has its own, with pictures, while the client runs. The field has that of the agent on screen. What comes back goes to the agent that it was for, and if that one is not on screen, the notice begins with its name.
- **draft-2** The texts outlive the client, on this device, also one that was sent and not confirmed (send-12). **ASK LUNA (2).** *W keeps it until the page goes, as the docs say. T shares it with all clients through the session.*
- **draft-3** Two tabs of a browser have the same drafts. Of each thread the text that was written last counts, in both, also when it was sent. The form for a new thread keeps what is on screen, as two tabs may start two threads.
- **history-1** What was sent is pushed into the history of the worker's machine and can be recalled. *A does neither.*
- **history-2** What the user chooses from the list of a plugin (`recall_prompt`) is in the field as if they had gone back to it, and `history_prev` and `history_next` go on from there. What was written before is behind the newest one.
- **history-3** The pictures of a draft with a text go aside with it while an earlier message is in the field, also those that are still read, and come back with it. `Unrecall` brings the draft back from any earlier message, and the draft says when there is one (`is_earlier`). Pictures without a text stay in the field, and go with the earlier message. Who changes the earlier message leaves the text of the draft, and its pictures come back into the field.
- **history-4** A screen without windows of plugins shows the list of the worker's machine as a dialog (`History`), the newest first. `/history` itself is left out. A choice is in the field as in history-2. One that is deleted is gone from the list and from the history of that machine, and the other clients of that thread hear of it, and drop it from an open list too. Clients of other threads on that machine see it when they next read the history. A deletion that fails reads the list again. A list that the client cannot read, from a worker of an older build, closes the dialog with a notice. A client of an older build reads no entry of the list that has ids: it has no history then, and only logs it. *A had no list.*

## Slash commands

- **slash-1** A text that begins with `/` never goes to the model as it is. *W and A send `/compcat` as a message.*
- **slash-2** An unknown command is back in the field, with `unknown command /compcat`. *T only tells.*
- **slash-3** `//x` reaches the model as `/x`. *W and A send both slashes.*
- **slash-4** What a command answers is a notice, also of commands that plugins ran. An answer of more than one line or 100 characters stays until the user closes it.
- **slash-8** A command that goes on beside the conversation is over for the queue at once. Its answer comes later (`replied`), as a notice that stays, below what the user ran.
- **slash-5** One that ran and failed gives a notice, and does not come back.
- **slash-7** The worker offers all that an argument can be, and the core finds in it what is typed, before it cuts the list off. Within `model{`, it is the option behind the last `{` or `,`.
- **slash-6** It is confirmed by a `session/sync` behind it, since its own answer comes when it ends.
- **slash-9** While `/new` or `/clear` is with the worker, nothing more goes out of the field. What was written behind it goes into the form for the new thread, behind what is there. If the command puts no form on screen, as one of a plugin may, it stays in the field. In the TUI, an Enter in the first 450 ms of the form starts nothing, and each such Enter begins that time again. *It went to the old thread.*

**For the interface:** its plan refuses unknown commands in the core "until the worker decides". The worker decides already. Recorded: `commands/run` with `/compcat` answers `unknown command /compcat`, with `/ compact` it answers `unknown command /`, and with `//literal` it prompts with `/literal`. So everything that begins with `/` can go there, and an old or missing list of commands does no harm. The answer to the sync can come before that error, so "not confirmed yet" does not tell a refusal from a failure. That the name is not in the list does. The scenarios accept both ways.

## Dialogs, shell commands

- **dialog-1** One at a time: going back, a plan, a login, MCP servers. Closing it ends what the worker still does for it.
- **dialog-2** Going back offers the newest prompt first. The one that was chosen is in the field again.
- **dialog-3** With the link, all of them go but the plan.
- **dialog-5** A plan is offered when it is written and the agent rests. Closed, it stays away until the next such turn, or until the user wants it. One that the agent submits (`plan_submit`) comes up at once, also when the user closed it before, and the end of that turn does not offer it again. While another dialog is open, it waits behind it. That of an agent behind another one waits until the user looks at that agent.
- **dialog-6** A login goes on in the background for 10 minutes, as the user goes to a browser for it. One that ends with the link is told.
- **shell-1** `!make` runs in a shell of the machine, and the agent reads the output with the next message. It does not with `!!make`. Stop ends both.
- **shell-2** They are in no journal, so they are on screen only while the thread is open. One that the link was lost for has failed.
- **shell-3** One that runs when the user leaves the thread goes on, and its link stays until it is over. Whoever comes back meanwhile gets that link again, with the command on screen, so that Stop ends it. While nobody looks, the link takes in all that happens but tells nothing. An ask of the agent waits there as on any other client, and what a plugin asks is refused with `-32010` at once, or it would wait for as long as the command runs. If the link breaks, a notice says that the command ended with it.

## Failures

- **fail-1** Why the last turn failed stays until the agent writes, calls or compacts, or the user sends something, a command too. *W keeps it after a command.*
- **fail-2** The end of a background job does not take it away. *W does.*
- **fail-3** It is told once, in the thread. *W adds a notice for each message that was in the turn.*
- **fail-4** A failed compaction counts. A cancelled one does not.
- **fail-5** It is known to who was not there: the journal has it, in the `state` record with `change.kind` `turn`. *Nobody reads that. The study says it is known only to who was there, which is wrong, so no new field of `InputState` is needed.*
- **fail-6** A `control_error` is a notice.
- **fail-7** While the machine cannot save the thread (`save_error` of `session/state`), its status says so before anything else, and the bars get it too.
- **fail-8** A queued message that was deleted leaves a cancelled turn that asked the model nothing. It takes no failure away and changes no context size.

## Folder gone

- **folder-1** It is read page by page through the daemon.
- **folder-2** Live text, "Working" and the queue go. *W keeps them.*
- **folder-3** Once the folder is back, the thread opens.
- **folder-4** Nothing can be sent, and the text stays.

## Other agents, requests of the worker

- **agents-1** Every agent has its own items, live text, state, queue and failure. *A knows only the main one.*
- **agents-2** Messages, drafts and stops are for the agent on screen.
- **agents-3** One that has ended refuses, and the message is back.
- **agents-4** A list of all agents has what each does, the beginning of what it said last, the size of its context and when it began, and the calls in the background below their agents. Who works is first, and the newest of those. While the list is there nothing in it changes its place. *Only for a client that has such a list on screen (`SessionAction::Tasks`), which is the ukai TUI.*
- **plugin-1** The worker asks its client to list, rename, start or read threads, and gets an answer. *A refuses, so `/rename` fails there. New.*
- **plugin-2** Notices of plugins are told, errors as such. The plugin that is on by default makes toasts of them. A screen that has no toasts tells what each of them says, once. One that has no windows says that there is one.
- **plugin-6** A screen without windows of plugins says so with each command (`text_only`), so that a plugin can answer in text instead. No client knows such a command by name.
- **plugin-3** `live` has the threads that run in this project on this machine and this one, `list` also those that rest there, and `list_all` those of all machines, which is what `/sessions` shows. A row has the names of its project and machine. `focused` is the one that the plugin runs in, and that one cannot be deleted from within. *Each was all threads of all machines.*
- **plugin-4** The context and the cost that plugins see are those of the journal, so a thread that is opened again has them too.
- **plugin-5** Each time a client opens a thread, or is back at it after a lost link, it tells its plugins that the thread is in front (`SessionFocusChanged`), after they have its views. *Only the makima TUI did.*

## Setup

- **setup-1** Thinking offers the settings that the model has, and what it holds now if that is none of them, with what goes out for it. It is the same list as in the makima TUI.

## What the study said

Confirmed by playing or reading: all of its list but these.

- **3** is gone: since `47c464bf2` the page deletes and edits what waits.
- **14** is worse than said, see items-7.
- **20 and 21** need nothing new in the worker, see slash.
- **"Why the last turn failed"** is in the journal, see fail-5.
- **6**: T does not only send the answer again, it also keeps the ask on screen.
- New: link-2, lists-5, start-3, follow-3, items-6 for A, stop-2, fail-5, plugin-1.

Found bugs worth a fix in today's clients, if the core takes long: stop-1 and send-2 in W, live-2 in both, items-7 in W.

## The scenarios

Each file is one. A client passes it if every step holds. The core passes all of them, natively and as the `ukai-core.wasm` of the page.

The messages are recordings of real daemons and workers (`ukai-tests/tests/daemon_workers`), some with one field changed. Records, ids and order are as they came. The Rust types read all of them and write them back the same, but for those that are unknown on purpose (`from_the_future`). That check was a throwaway test.

| Field | |
|---|---|
| `about`, `behaviour` | one sentence, and the ids above |
| `over: "net"` | the client dials machines. Otherwise it has a daemon that takes its streams |
| `stored` | what an enrolled device kept: `key`, `first`, `relay`, `machines` |
| `taste` | see above |
| `steps` | one after the other. After each, everything that follows from it has happened |

Every step is one of these. Time passes only with `wait`.

| Step | |
|---|---|
| `{"include": file}` | the steps in that file |
| `{"user": ..}` | what the user does. `ukai-core/tests/scenarios/client.rs` has all of it |
| `{"wait": ms}` | |
| `{"see": view}`, `{"see_no": path}` | a part of what the user sees. Fields that are not named may be anything. A list has exactly these entries. `{"has": text}` is a text with that in it. `notices` are all since the last look at them |
| `{"on": s, "expect": m, "as": a}` | the client sent a message with these fields on stream `s`, and not those in `without`. It is used up. The order among several does not count. The first one gives a new stream its name |
| `{"on": s, "expect_one": [..]}`, `"never": m`, `"skip": true` | exactly one of these was sent, nothing like `m` was sent on any stream, forget what was sent so far |
| `{"on": s, "answer": a, "result": ..}` or `"error"` | answers the message called `a` |
| `{"on": s, "whenever": m, "result": ..}` or `"error"` | answers each such message by itself from now on |
| `{"on": s, "say": m or [..]}` | the other end says this. `{"$id": a}` in it is the id of the message called `a` |
| `{"on": s, "raw": line, "then": m}` | a line as it is, and a message in the same chunk |
| `{"on": s, "cut": reason}`, `"closed": bool` | the stream ends, or whether the client closed it |
| `{"daemon": "gone"}`, `"back"` | all streams and links end, and no new one opens until it is back |
| `{"hello": ..}` | the answer to each `_ukai/hello` from now on. At first that is `parts/welcome.json` |
| `{"dial": node, "relay": r}`, `{"only_dial": node}`, `{"no_dial": true}` | what is being dialed |
| `{"link": node, "up": s}` or `"fails": reason` | the dial is answered. `s` is the stream on which nodes greet each other |
| `{"stored": slot, "is": ..}` | another tab saved this, or deleted the slot with `null` |
| `{"slot_is_empty": slot}` | nothing is stored there |
| `{"image": name, "is": "read"}` or `"failed"` | a picture that was still being read |
| `{"keys": n}` | the client has used so many keys |

`cargo nextest run -p ukai-core -p ukai-web` plays them.

## Questions for luna

1. **A message comes back while you write another one** (send-5). It goes before what you write, as in the app. Or it stays in a notice, as in the TUI. I would take the first: text in a notice gets lost.
2. **Drafts** (draft-2). They outlive the client, on that device only. Or they end with the page, as the docs say today. Or they are shared with all clients, as in the TUI. I would take the first, and change the docs.
3. **A thread on a machine that is off** (follow-6). It opens, says so and waits. Or it cannot be opened, as on the page. I would take the first.
4. **Asks during a lost link** (asks-6). They stay, and your answer goes out when the link is back, as in the TUI. That can be minutes later. Or they go and come again. I would take the first: it is what you decided, and it only counts if the same ask still waits.
5. **Stop with messages waiting** (stop-1). They come back into the field, as in the app. The TUI throws them away. I would do the same in the TUI.
