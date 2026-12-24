package pm.l4.ukai

import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import net.ln4.ukai.core.Ask
import net.ln4.ukai.core.Contact
import net.ln4.ukai.core.CopyPlan
import net.ln4.ukai.core.CoreException
import net.ln4.ukai.core.CoreInterface
import net.ln4.ukai.core.CoreListener
import net.ln4.ukai.core.Item
import net.ln4.ukai.core.Live
import net.ln4.ukai.core.MachineChoice
import net.ln4.ukai.core.Model
import net.ln4.ukai.core.NewThread
import net.ln4.ukai.core.NoHandle
import net.ln4.ukai.core.PermissionChoice
import net.ln4.ukai.core.Placement
import net.ln4.ukai.core.Queued
import net.ln4.ukai.core.Route
import net.ln4.ukai.core.Sent
import net.ln4.ukai.core.Started
import net.ln4.ukai.core.Thread
import net.ln4.ukai.core.ThreadHandle
import net.ln4.ukai.core.ThreadLink
import net.ln4.ukai.core.ThreadListener
import net.ln4.ukai.core.ThreadState
import net.ln4.ukai.core.ThreadStatus
import net.ln4.ukai.core.Ticket
import net.ln4.ukai.core.ToolState
import net.ln4.ukai.core.World

private const val ANSWER_MS = 350L
private const val LETTERS_AT_ONCE = 7
private const val FRAME_MS = 33L

/** A core without machines behind it, for work on the screens. A message with "refuse" in it comes back. */
class FakeCore(private val listener: CoreListener, private val scene: String) : CoreInterface {
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default.limitedParallelism(1))
    private var world = if (scene == "empty") Sample.emptyWorld else Sample.world()
    private var enrolled = scene != "enroll"

    override fun isEnrolled() = enrolled

    override suspend fun enroll(ticket: Ticket, name: String) {
        delay(ANSWER_MS * 4)
        enrolled = true
        start()
    }

    override fun start() {
        scope.launch {
            val now = System.currentTimeMillis()
            when (scene) {
                "connecting" -> return@launch listener.contact(Contact.Connecting)
                "refused" -> return@launch listener.contact(Contact.Refused("desk says that this phone was revoked on 14 December."))
                "lost" -> listener.contact(Contact.Lost((now - 134_000).toULong(), "desk does not answer"))
                else -> listener.contact(Contact.Connected(Sample.DESK, true))
            }
            listener.world(world)
        }
    }

    override fun stop() = Unit

    override fun networkChanged() = Unit

    override fun forget() {
        enrolled = false
    }

    override suspend fun route(text: String, project: String?, machine: String?): Route {
        delay(ANSWER_MS)
        val home = world.projects.find { it.id == project }
        val machines = world.workMachines.map {
            val place = when {
                !it.online -> Placement.OFFLINE
                home == null -> Placement.SCRATCH
                home.machine == it.id -> Placement.PRIMARY
                home.copies.any { copy -> copy.machine == it.id } -> Placement.HAS_COPY
                else -> Placement.WILL_COPY
            }
            MachineChoice(it.id, it.name, place)
        }
        val chosen = machines.find { it.machine == machine } ?: machines.find { it.place == Placement.PRIMARY } ?: machines.first()
        return Route(text, project, chosen.machine, machine != null, chosen.place, null, machines)
    }

    override suspend fun copyPlan(project: String, machine: String): CopyPlan {
        delay(ANSWER_MS * 2)
        return CopyPlan(Sample.DESK, 18_204UL, 1_288_490_188UL, listOf("node_modules is left out."), null)
    }

    override suspend fun models(machine: String, refresh: Boolean): List<Model> {
        delay(ANSWER_MS * 2)
        return Sample.models
    }

    override suspend fun startThread(thread: NewThread): Started {
        delay(ANSWER_MS)
        val route = route(thread.text, thread.project, thread.machine)
        if (route.place == Placement.OFFLINE && thread.copyFrom == null) {
            val copies = world.projects.first { it.id == thread.project }.copies
            return Started.ChooseSource(thread, "nas is offline", copies)
        }
        if (route.place == Placement.WILL_COPY && !thread.confirmed) {
            return Started.ConfirmCopy(thread, copyPlan(thread.project.orEmpty(), route.machine))
        }
        val id = "new ${world.threads.size}"
        val now = System.currentTimeMillis().toULong()
        val made = Thread(id, route.machine, thread.project, thread.text, "", now, ThreadState.Working, true, false, 0UL)
        change(world.copy(threads = listOf(made) + world.threads))
        return Started.Thread(route.machine, id)
    }

    override suspend fun stopThread(id: String) {
        delay(ANSWER_MS)
        setState(id, ThreadState.Resting)
    }

    override suspend fun deleteThread(id: String) {
        delay(ANSWER_MS)
        if (id == "release") throw CoreException.Failed("desk is busy with this thread. Try again in a moment")
        change(world.copy(threads = world.threads.filter { it.id != id }))
    }

    override fun openThread(id: String, listener: ThreadListener): ThreadHandle = FakeThread(id, listener)

    private fun change(next: World) {
        world = next
        listener.world(next)
    }

    private fun setState(id: String, state: ThreadState) {
        change(world.copy(threads = world.threads.map { if (it.id == id) it.copy(state = state) else it }))
    }

    private inner class FakeThread(private val id: String, private val to: ThreadListener) : ThreadHandle(NoHandle) {
        private val info = world.threads.find { it.id == id }
        private val items = Sample.items(id, info?.title.orEmpty()).toMutableList()
        private var asks = Sample.asks(id)
        private var turn: Job? = null
        private var sends = 0UL
        private var queued = Sample.queued(id)

        /** Longer than the screen, as answers can be. */
        private val reply = if (scene == "long") Sample.REPLY + "\n\n" + Sample.REPLY else Sample.REPLY

        init {
            scope.launch {
                delay(ANSWER_MS)
                to.items(0u, items.toList())
                val failure = (info?.state as? ThreadState.Failed)?.reason
                val works = info?.state is ThreadState.Working || asks.isNotEmpty()
                to.status(ThreadStatus(works, queued, failure))
                to.asks(asks)
                to.link(
                    when {
                        info?.readOnly == true -> ThreadLink.ReadOnly
                        info?.online == false -> ThreadLink.Lost(info.updatedAtMs, "nas is offline")
                        else -> ThreadLink.Ready
                    },
                )
                if (works && asks.isEmpty()) reply()
            }
        }

        override fun send(text: String): ULong {
            val sent = ++sends
            scope.launch {
                delay(ANSWER_MS * 2)
                if ("refuse" in text) return@launch to.sent(sent, Sent.Returned(text, "the thread runs in another client"))
                to.sent(sent, Sent.Taken)
                add(Item.User(text, 0u))
                reply()
            }
            return sent
        }

        override fun deleteQueued(id: String) {
            unqueue(id)
        }

        override fun editQueued(id: String, isWritten: Boolean) {
            if (isWritten) return listener.notice("Send or clear what you are writing first", false, this.id)
            unqueue(id)?.let { to.unqueued(it.text) }
        }

        private fun unqueue(id: String): Queued? {
            val gone = queued.find { it.id == id }
            if (gone == null) listener.notice("Too late: the agent has this already", false, this.id)
            queued = queued.filter { it.id != id }
            to.status(ThreadStatus(true, queued, null))
            return gone
        }

        override fun cancel() {
            turn?.cancel()
            queued = emptyList()
            scope.launch {
                to.live(Live("", "", null))
                asks = emptyList()
                to.asks(asks)
                add(Item.Note("Stopped by you", false))
                rest()
            }
        }

        override fun leave() {
            turn?.cancel()
        }

        override fun answerPermission(ask: String, choice: PermissionChoice) {
            scope.launch {
                delay(ANSWER_MS)
                settle(ask)
                if (asks.isNotEmpty()) return@launch
                val isDenied = choice is PermissionChoice.Deny || choice is PermissionChoice.DenyWithGuidance
                if (!isDenied) runCall()
                reply()
            }
        }

        override fun answerQuestion(ask: String, answers: List<List<String>>?) {
            scope.launch {
                delay(ANSWER_MS)
                settle(ask)
                reply()
            }
        }

        override fun answerOther(ask: String) = answerQuestion(ask, null)

        override suspend fun toolBody(call: String): String {
            delay(ANSWER_MS)
            return Sample.body(call)
        }

        private fun settle(ask: String) {
            asks = asks.filter { it.key != ask }
            to.asks(asks)
            if (asks.isEmpty()) setState(id, ThreadState.Working)
        }

        private fun add(item: Item) {
            items += item
            to.items((items.size - 1).toUInt(), listOf(item))
        }

        private suspend fun runCall() {
            val begun = items.indexOfLast { it is Item.Tool && it.state == ToolState.RUNNING }.takeIf { it >= 0 } ?: return
            val call = items[begun] as Item.Tool
            val said = Sample.output.lines()
            for (count in 1..said.size) {
                delay(120)
                items[begun] = call.copy(lines = said.take(count).takeLast(4))
                to.items(begun.toUInt(), items.drop(begun))
            }
            items[begun] = call.copy(state = ToolState.DONE, lines = said.take(4), durationMs = 8_240UL)
            to.items(begun.toUInt(), items.drop(begun))
        }

        private fun reply() {
            turn?.cancel()
            turn = scope.launch {
                to.status(ThreadStatus(true, queued, null))
                delay(900)
                for (count in 1..Sample.THOUGHT.length step LETTERS_AT_ONCE) {
                    to.live(Live("", Sample.THOUGHT.take(count), null))
                    delay(FRAME_MS)
                }
                if (scene == "retry") to.live(Live("", "", "The provider is overloaded. Trying again in 8 s."))
                if (scene == "retry") return@launch
                for (count in 1..reply.length step LETTERS_AT_ONCE) {
                    to.live(Live(reply.take(count), Sample.THOUGHT, null))
                    delay(FRAME_MS)
                }
                to.live(Live("", "", null))
                items += Item.Thinking(Sample.THOUGHT)
                add(Item.Agent(reply))
                rest()
            }
        }

        private fun rest() {
            queued = emptyList()
            to.status(ThreadStatus(false, emptyList(), null))
            setState(id, ThreadState.Idle)
        }
    }
}
