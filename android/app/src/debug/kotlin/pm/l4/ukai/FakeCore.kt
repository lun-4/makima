package pm.l4.ukai

import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import net.ln4.ukai.core.Action
import net.ln4.ukai.core.Agent
import net.ln4.ukai.core.ComposeAction
import net.ln4.ukai.core.Contact
import net.ln4.ukai.core.CoreException
import net.ln4.ukai.core.CoreInterface
import net.ln4.ukai.core.Draft
import net.ln4.ukai.core.Field
import net.ln4.ukai.core.Item
import net.ln4.ukai.core.Listener
import net.ln4.ukai.core.Live
import net.ln4.ukai.core.MachineChoice
import net.ln4.ukai.core.NewThread
import net.ln4.ukai.core.NewThreadAction
import net.ln4.ukai.core.Notice
import net.ln4.ukai.core.PermissionChoice
import net.ln4.ukai.core.Place
import net.ln4.ukai.core.Placement
import net.ln4.ukai.core.SourceAnswer
import net.ln4.ukai.core.StartQuestion
import net.ln4.ukai.core.Status
import net.ln4.ukai.core.Thread
import net.ln4.ukai.core.ThreadAction
import net.ln4.ukai.core.ThreadLink
import net.ln4.ukai.core.ThreadPart
import net.ln4.ukai.core.ThreadState
import net.ln4.ukai.core.ToolState
import net.ln4.ukai.core.View
import net.ln4.ukai.core.Waiting
import org.json.JSONObject

private const val ANSWER_MS = 350L
private const val LETTERS_AT_ONCE = 7
private const val FRAME_MS = 33L
private const val COPY_BYTES = 1_288_490_188UL
private val NOTHING_LIVE = Live(true, "", "", null, null, emptyList(), null)

/** A core without machines behind it, for work on the screens. A message with "refuse" in it comes back. */
class FakeCore(private val listener: Listener, private val scene: String) : CoreInterface {
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default.limitedParallelism(1))
    private var world = if (scene == "empty") Sample.emptyWorld else Sample.world()
    private var isEnrolled = scene != "enroll"
    private var form: NewThread? = null
    private var revision = 0u
    private val threads = mutableMapOf<String, FakeThread>()

    override fun awake() {
        scope.launch { begin() }
    }

    override fun asleep() = Unit

    override fun ticketProblem(text: String, needsRelay: Boolean): String? = null

    override suspend fun attachment(thread: String, id: UInt): String =
        throw CoreException.Failed("no picture is attached here")

    override suspend fun ask(method: String, params: String): String {
        delay(ANSWER_MS)
        val id = JSONObject(params).getString("thread")
        when {
            method.endsWith("stop") -> setState(id, ThreadState.Resting)
            id == "release" -> throw CoreException.Failed("desk is busy with this thread. Try again in a moment")
            else -> change(world.copy(threads = world.threads.filter { it.id != id }))
        }
        return "null"
    }

    override fun act(action: Action) {
        scope.launch {
            when (action) {
                is Action.Enroll -> {
                    show(View.Contact(Contact.Enrolling))
                    delay(ANSWER_MS * 4)
                    isEnrolled = true
                    begin()
                }
                is Action.Forget -> {
                    isEnrolled = false
                    begin()
                }
                is Action.NewThread -> fill(action.v1)
                is Action.Open -> threads[action.thread] = FakeThread(action.thread).also { it.begin() }
                is Action.Leave -> threads.remove(action.thread)?.leave()
                is Action.Thread -> threads[action.thread]?.act(action.act)
                is Action.Rename, is Action.Ask, is Action.Revoke, is Action.Appear, is Action.Resize -> Unit
            }
        }
    }

    private fun show(vararg views: View) = listener.show(views.asList())

    private fun begin() {
        val now = System.currentTimeMillis()
        val contact = when {
            !isEnrolled -> Contact.Out(false, null)
            scene == "connecting" -> Contact.Connecting
            scene == "refused" -> Contact.Refused("desk says that this phone was revoked on 14 December.")
            scene == "lost" -> Contact.Lost((now - 134_000).toULong(), "desk does not answer")
            else -> Contact.Connected(Sample.DESK, true)
        }
        // What was there before the link was lost stays.
        if (contact is Contact.Lost) show(View.Contact(Contact.Connected(Sample.DESK, true)))
        change(world)
        show(View.Contact(contact))
    }

    private fun change(next: World) {
        world = next
        show(View.Machines(next.machines), View.Projects(next.projects), View.Threads(next.threads))
    }

    private fun setState(id: String, state: ThreadState) {
        change(world.copy(threads = world.threads.map { if (it.id == id) it.copy(state = state) else it }))
    }

    private fun field(text: String) = Field(++revision, text, text.codePointCount(0, text.length).toUInt())

    private suspend fun fill(action: NewThreadAction) {
        val before = form
        val next = when (action) {
            is NewThreadAction.Open -> routed(EMPTY.copy(field = field(""), project = action.project))
            is NewThreadAction.Close -> null
            is NewThreadAction.Write -> before?.copy(field = action.v1.run { Field(revision, text, caret) })
            is NewThreadAction.Project -> before?.let { routed(it.copy(project = action.project)) }
            is NewThreadAction.Machine -> before?.let { routed(it.copy(machine = action.machine)) }
            is NewThreadAction.Model -> before?.copy(model = action.model)
            is NewThreadAction.Models -> before?.also { delay(ANSWER_MS * 2) }?.copy(models = Sample.models)
            is NewThreadAction.Start -> before?.let(::started)
            is NewThreadAction.Answer -> before?.copy(question = null)?.also { if (action.v1 !is SourceAnswer.No) make(it) }
            is NewThreadAction.Take -> before
        }
        if (next == before) return
        // The form may have been closed by a new thread.
        form = next.takeIf { action is NewThreadAction.Open || form != null }
        show(View.NewThread(form))
    }

    private fun routed(form: NewThread): NewThread {
        val home = world.projects.find { it.id == form.project }
        val machines = world.workMachines.map {
            val placement = when {
                !it.isOnline -> Placement.Offline
                home == null -> Placement.Scratch
                home.machine == it.id -> Placement.Primary
                home.copies.any { copy -> copy.machine == it.id } -> Placement.HasCopy
                else -> Placement.WillCopy(COPY_BYTES)
            }
            MachineChoice(it.id, it.name, placement)
        }
        val chosen = machines.find { it.machine == form.machine }
            ?: machines.find { it.placement is Placement.Primary }
            ?: machines.first()
        return form.copy(machine = chosen.machine, machines = machines, models = null, model = null)
    }

    private fun started(form: NewThread): NewThread {
        val placement = form.machines.find { it.machine == form.machine }?.placement
        val copies = world.projects.find { it.id == form.project }?.copies.orEmpty()
        return when {
            placement is Placement.Offline -> form.copy(question = StartQuestion.ChooseSource("nas is offline", copies))
            placement is Placement.WillCopy -> form.copy(
                question = StartQuestion.Copy(Sample.DESK, 18_204UL, COPY_BYTES, listOf("node_modules is left out."), null),
            )
            else -> form.also(::make)
        }
    }

    private fun make(from: NewThread) {
        val id = "new ${world.threads.size}"
        val now = System.currentTimeMillis().toULong()
        val machine = from.machine ?: Sample.DESK
        val made = Thread(id, machine, from.project, from.field.text, "", now, ThreadState.Working, true, false, 0UL)
        change(world.copy(threads = listOf(made) + world.threads))
        form = null
        show(View.NewThread(null), View.Go(Place.Thread(id)))
    }

    private inner class FakeThread(private val id: String) {
        private val info = world.threads.find { it.id == id }
        private val items = Sample.items(id, info?.title.orEmpty()).toMutableList()
        private var asks = Sample.asks(id)
        private var turn: Job? = null
        private var queued = Sample.queued(id)
        private var written = field("")

        /** Longer than the screen, as answers can be. */
        private val reply = if (scene == "long") Sample.REPLY + "\n\n" + Sample.REPLY else Sample.REPLY

        private fun tell(vararg parts: ThreadPart) = listener.show(parts.map { View.Thread(id, it) })

        suspend fun begin() {
            tell(ThreadPart.Link(ThreadLink.Opening), ThreadPart.Title(info?.title.orEmpty()))
            write("")
            delay(ANSWER_MS)
            val failure = (info?.state as? ThreadState.Failed)?.reason
            val works = info?.state is ThreadState.Working || asks.isNotEmpty()
            val link = when {
                info?.isReadOnly == true -> ThreadLink.ReadOnly
                info?.isOnline == false -> ThreadLink.Lost(info.updatedAt, "nas is offline")
                else -> ThreadLink.Ready
            }
            val agents = if (id == "review") listOf(Agent("main", ""), Agent("tests", "tests")) else listOf(Agent("main", ""))
            tell(
                ThreadPart.Agents(agents, "main"),
                ThreadPart.Items(items.size.toUInt(), 0u, items.toList()),
                ThreadPart.Status(Status(works, failure)),
                ThreadPart.Waiting(Waiting(emptyList(), queued, false)),
                ThreadPart.Asks(asks),
                ThreadPart.Link(link),
            )
            if (works && asks.isEmpty()) reply()
        }

        fun leave() {
            turn?.cancel()
        }

        suspend fun act(action: ThreadAction) {
            when (action) {
                is ThreadAction.Compose -> compose(action.v1)
                is ThreadAction.Look -> if (action.isSeen) {
                    delay(ANSWER_MS)
                    tell(ThreadPart.Body(action.call, Sample.body(action.call), null, null))
                }
                is ThreadAction.Stop, is ThreadAction.StopAsker -> stop()
                is ThreadAction.DeleteQueued -> unqueue(action.id)
                is ThreadAction.EditQueued ->
                    if (written.text.isEmpty()) unqueue(action.id)?.let(::write) else notice("Send or clear what you are writing first")
                is ThreadAction.Permit -> {
                    settle(action.ask)
                    delay(ANSWER_MS)
                    if (asks.isNotEmpty()) return
                    when (action.choice) {
                        PermissionChoice.AllowOnce, PermissionChoice.AllowSession,
                        PermissionChoice.AllowProject, PermissionChoice.AllowAlways -> runCall()
                        else -> Unit
                    }
                    reply()
                }
                is ThreadAction.Answer -> settle(action.ask).also { reply() }
                is ThreadAction.Done -> settle(action.ask).also { reply() }
                else -> Unit
            }
        }

        private suspend fun compose(action: ComposeAction) {
            when (action) {
                is ComposeAction.Write -> written = action.v1.run { Field(revision, text, caret) }
                is ComposeAction.Send -> send(written.text)
                else -> Unit
            }
        }

        private suspend fun send(text: String) {
            write("")
            tell(ThreadPart.Waiting(Waiting(listOf(text), queued, false)))
            delay(ANSWER_MS * 2)
            tell(ThreadPart.Waiting(Waiting(emptyList(), queued, false)))
            if ("refuse" in text) {
                write(text)
                return notice("the thread runs in another client", isError = true)
            }
            add(Item.User(text, 0u))
            reply()
        }

        /** As the core does, over what the user has there. */
        private fun write(text: String) {
            written = field(text)
            tell(ThreadPart.Draft(Draft(written, emptyList(), emptyList(), false, false)))
        }

        private fun notice(text: String, isError: Boolean = false) = show(View.Notice(Notice(text, isError, null, false)))

        private fun unqueue(id: String): String? {
            val gone = queued.find { it.id == id }
            if (gone == null) notice("Too late: the agent has this already")
            queued = queued.filter { it.id != id }
            tell(ThreadPart.Waiting(Waiting(emptyList(), queued, false)))
            return gone?.text
        }

        private fun stop() {
            turn?.cancel()
            asks = emptyList()
            tell(ThreadPart.Live(NOTHING_LIVE), ThreadPart.Asks(asks))
            if (queued.isNotEmpty()) write(queued.joinToString("\n\n") { it.text })
            add(Item.Note("Stopped by you", false))
            rest()
        }

        private fun settle(ask: String) {
            asks = asks.filter { it.key != ask }
            tell(ThreadPart.Asks(asks))
            if (asks.isEmpty()) setState(id, ThreadState.Working)
        }

        private fun add(item: Item) {
            items += item
            tellFrom(items.lastIndex)
        }

        private fun tellFrom(at: Int) =
            tell(ThreadPart.Items(items.size.toUInt(), at.toUInt(), items.drop(at)))

        private suspend fun runCall() {
            val begun = items.indexOfLast { it is Item.Tool && it.state == ToolState.RUNNING }.takeIf { it >= 0 } ?: return
            val call = items[begun] as Item.Tool
            val said = Sample.output.lines()
            for (count in 1..said.size) {
                delay(120)
                items[begun] = call.copy(lines = said.take(count).takeLast(4))
                tellFrom(begun)
            }
            items[begun] = call.copy(state = ToolState.DONE, lines = said.take(4), durationMs = 8_240UL)
            tellFrom(begun)
        }

        private fun reply() {
            turn?.cancel()
            turn = scope.launch {
                tell(ThreadPart.Status(Status(true, null)))
                delay(900)
                write(Sample.THOUGHT) { NOTHING_LIVE.copy(isAnew = false, thinking = it) }
                if (scene == "retry") {
                    val retry = "The provider is overloaded. Trying again in 8 s."
                    return@launch tell(ThreadPart.Live(NOTHING_LIVE.copy(retry = retry)))
                }
                write(reply) { NOTHING_LIVE.copy(isAnew = false, text = it) }
                items += Item.Thinking(Sample.THOUGHT, null)
                tell(ThreadPart.Live(NOTHING_LIVE))
                items += Item.Agent(reply, null, 0u)
                tellFrom(items.size - 2)
                rest()
            }
        }

        private suspend fun write(text: String, live: (String) -> Live) = text.chunked(LETTERS_AT_ONCE).forEach {
            tell(ThreadPart.Live(live(it)))
            delay(FRAME_MS)
        }

        private fun rest() {
            queued = emptyList()
            tell(ThreadPart.Status(Status(false, null)), ThreadPart.Waiting(Waiting(emptyList(), queued, false)))
            setState(id, ThreadState.Idle)
        }
    }
}
