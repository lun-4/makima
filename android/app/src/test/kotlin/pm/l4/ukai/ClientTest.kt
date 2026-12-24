package pm.l4.ukai

import androidx.compose.ui.text.TextRange
import androidx.compose.ui.text.input.TextFieldValue
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.test.TestScope
import kotlinx.coroutines.test.UnconfinedTestDispatcher
import kotlinx.coroutines.test.runTest
import net.ln4.ukai.core.Ask
import net.ln4.ukai.core.Contact
import net.ln4.ukai.core.CopyPlan
import net.ln4.ukai.core.CoreInterface
import net.ln4.ukai.core.CoreListener
import net.ln4.ukai.core.Machine
import net.ln4.ukai.core.MachineChoice
import net.ln4.ukai.core.Model
import net.ln4.ukai.core.NewThread
import net.ln4.ukai.core.NoHandle
import net.ln4.ukai.core.PermissionChoice
import net.ln4.ukai.core.Placement
import net.ln4.ukai.core.Project
import net.ln4.ukai.core.Queued
import net.ln4.ukai.core.Route
import net.ln4.ukai.core.Sent
import net.ln4.ukai.core.Started
import net.ln4.ukai.core.Thread
import net.ln4.ukai.core.ThreadHandle
import net.ln4.ukai.core.ThreadLink
import net.ln4.ukai.core.ThreadListener
import net.ln4.ukai.core.ThreadState
import net.ln4.ukai.core.Ticket
import net.ln4.ukai.core.World
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test

private const val THREAD = "t"

private class ScriptedCore : CoreInterface {
    val routes = mutableListOf<CompletableDeferred<Route>>()
    val started = mutableListOf<NewThread>()
    val unqueued = mutableListOf<String>()
    var outcome: Started = Started.Thread("desk", "made")
    /** Told while `send` still runs, as the core may on its own thread. */
    var whileSending: (ULong) -> Unit = {}

    override fun isEnrolled() = true
    override suspend fun enroll(ticket: Ticket, name: String) = Unit
    override fun start() = Unit
    override fun stop() = Unit
    override fun networkChanged() = Unit
    override fun forget() = Unit
    override suspend fun route(text: String, project: String?, machine: String?): Route =
        CompletableDeferred<Route>().also { routes += it }.await()
    override suspend fun copyPlan(project: String, machine: String) = CopyPlan("desk", 1UL, 2048UL, emptyList(), null)
    override suspend fun models(machine: String, refresh: Boolean) = listOf(Model("a/$machine", "a"))
    override suspend fun startThread(thread: NewThread): Started = outcome.also { started += thread }
    override suspend fun stopThread(id: String) = Unit
    override suspend fun deleteThread(id: String) = Unit
    override fun openThread(id: String, listener: ThreadListener): ThreadHandle = object : ThreadHandle(NoHandle) {
        private var sends = 0UL
        override fun send(text: String): ULong = (++sends).also(whileSending)
        override fun answerPermission(ask: String, choice: PermissionChoice) = Unit
        override fun deleteQueued(id: String) { unqueued += "delete $id" }
        override fun editQueued(id: String, isWritten: Boolean) { unqueued += "edit $id $isWritten" }
        override fun leave() = Unit
    }
}

@OptIn(ExperimentalCoroutinesApi::class)
class ClientTest {
    private val core = ScriptedCore()

    private fun TestScope.client() = Client(TestScope(UnconfinedTestDispatcher(testScheduler))) { _: CoreListener -> core }

    private fun route(machine: String, place: Placement = Placement.PRIMARY, project: String? = null) =
        Route("", project, machine, false, place, null, listOf(MachineChoice(machine, machine, place)))

    @Test
    fun a_message_that_comes_back_goes_before_what_was_written_since() = runTest {
        val client = client()
        val thread = OpenThread(THREAD, client)
        client.drafts[THREAD] = " first "
        thread.send()
        assertEquals("", client.drafts[THREAD])
        assertEquals(listOf("first"), thread.outgoing.map { it.text })
        client.drafts[THREAD] = "second"
        // The user may have left the thread by then.
        thread.close()
        thread.sent(1UL, Sent.Returned("first", "too late"))
        assertEquals("first\n\nsecond", client.drafts[THREAD])
        assertEquals(Notice("Your message is back: too late.", true, THREAD), client.notice)
        assertTrue(thread.outgoing.isEmpty())
    }

    @Test
    fun a_message_that_is_taken_at_once_does_not_stay_as_sending() = runTest {
        val client = client()
        val thread = OpenThread(THREAD, client)
        core.whileSending = { thread.sent(it, Sent.Taken) }
        client.drafts[THREAD] = "quick"
        thread.send()
        assertTrue(thread.outgoing.isEmpty())
    }

    @Test
    fun an_answered_ask_is_open_again_when_the_link_broke() = runTest {
        val thread = OpenThread(THREAD, client())
        val ask = Ask.Permission("p", null, "bash", "ls", emptyList())
        thread.asks(listOf(ask))
        thread.answer(ask, PermissionChoice.AllowOnce)
        assertTrue(thread.openAsks.isEmpty())
        thread.link(ThreadLink.Lost(0UL, "gone"))
        assertEquals(listOf(ask), thread.openAsks)
    }

    @Test
    fun a_late_answer_about_an_earlier_choice_is_ignored() = runTest {
        val form = NewThreadForm(client(), backgroundScope) {}
        form.choose(machine = "slow")
        testScheduler.runCurrent()
        form.choose(machine = "fast")
        testScheduler.runCurrent()
        core.routes[1].complete(route("fast"))
        testScheduler.runCurrent()
        core.routes[0].complete(route("slow"))
        testScheduler.runCurrent()
        assertEquals("fast", form.route?.machine)
    }

    @Test
    fun another_machine_takes_the_chosen_model_away() = runTest {
        val form = NewThreadForm(client(), backgroundScope) {}
        form.choose()
        testScheduler.runCurrent()
        core.routes[0].complete(route("desk"))
        testScheduler.runCurrent()
        form.model = "a/big"
        form.choose(machine = "laptop")
        testScheduler.runCurrent()
        core.routes[1].complete(route("laptop", Placement.WILL_COPY, "shop"))
        testScheduler.runCurrent()
        assertNull(form.model)
        assertEquals(2048UL, form.plan?.bytes)
    }

    @Test
    fun the_text_stays_until_a_thread_was_started_with_it() = runTest {
        val client = client()
        var opened: String? = null
        val form = NewThreadForm(client, backgroundScope) { opened = it }
        form.type(TextFieldValue("fix it"))
        core.outcome = Started.ConfirmCopy(NewThread("fix it", "shop", "laptop", null), CopyPlan("desk", 1UL, 1UL, emptyList(), null))
        form.start()
        testScheduler.runCurrent()
        assertNull(opened)
        assertEquals("fix it", NewThreadForm(client, backgroundScope) {}.input.text)
        core.outcome = Started.Thread("laptop", "made")
        form.start((form.question as Started.ConfirmCopy).next.copy(confirmed = true))
        testScheduler.runCurrent()
        assertEquals("made", opened)
        assertEquals(listOf(false, true), core.started.map { it.confirmed })
        assertEquals("", client.drafts[NewThreadForm.DRAFT])
    }

    @Test
    fun a_mention_becomes_a_choice_and_leaves_the_text() = runTest {
        val form = NewThreadForm(client(), backgroundScope) {}
        val world = World(
            listOf(Machine("m1", "desk", true, false, false), Machine("m2", "a phone", true, true, false)),
            listOf(Project("p1", "shop", "m1", "/shop", emptyList(), emptyList(), emptyList())),
            emptyList(),
            null,
        )
        form.type(TextFieldValue("in @sh the tests", TextRange(6)))
        val found = form.mentions(world)
        assertEquals(listOf(Mention.OfProject("p1", "shop")), found)
        form.take(found.single())
        assertEquals("in  the tests", form.input.text)
        assertEquals(TextRange(3), form.input.selection)
        assertEquals("p1", form.project)
        form.type(TextFieldValue("mail a@d"))
        form.type(TextFieldValue("mail a@d", TextRange(8)))
        assertTrue(form.mentions(world).isEmpty())
    }

    @Test
    fun a_waiting_message_is_edited_only_in_a_free_field() = runTest {
        val client = client()
        val thread = OpenThread(THREAD, client)
        val waiting = Queued("message 1", "first", 0u, null)
        thread.edit(waiting)
        client.drafts[THREAD] = "something"
        thread.edit(waiting)
        thread.delete(waiting)
        assertEquals(listOf("edit message 1 false", "edit message 1 true", "delete message 1"), core.unqueued)
    }

    @Test
    fun messages_that_waited_come_back_in_their_order() = runTest {
        val client = client()
        val thread = OpenThread(THREAD, client)
        client.drafts[THREAD] = "third"
        thread.unqueued("second")
        thread.unqueued("first")
        assertEquals("first\n\nsecond\n\nthird", client.drafts[THREAD])
        assertNull(client.notice)
    }

    @Test
    fun a_thread_waits_since_it_asked_and_not_since_its_turn_began() {
        val begun = 1_000UL
        fun world(vararg states: ThreadState) =
            World(emptyList(), emptyList(), states.mapIndexed { at, state -> Thread("$at", "m", null, "", "", begun, state, true, false, 0UL) }, null)
        val asks = ThreadState.WaitsForPermission
        // Nobody knows how long the first has waited. The second begins while the phone looks on.
        val first = waitingSince(emptyMap(), world(asks, ThreadState.Working), wasWatching = false, nowMs = 60_000)
        assertEquals(mapOf("0" to begun), first)
        val second = waitingSince(first, world(asks, asks), wasWatching = true, nowMs = 70_000)
        assertEquals(mapOf("0" to begun, "1" to 70_000UL), second)
        val answered = waitingSince(second, world(ThreadState.Working, asks), wasWatching = true, nowMs = 80_000)
        assertEquals(90_000UL, waitingSince(answered, world(asks, asks), wasWatching = true, nowMs = 90_000)["0"])
    }

    @Test
    fun forgetting_leaves_nothing_behind() = runTest {
        val client = client()
        client.drafts[THREAD] = "secret"
        client.contact(Contact.Refused("out"))
        client.forget()
        assertEquals("", client.drafts[THREAD])
        assertEquals(Contact.Connecting, client.contact)
    }
}
