package pm.l4.ukai

import androidx.compose.ui.text.TextRange
import androidx.compose.ui.text.input.TextFieldValue
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.test.TestScope
import kotlinx.coroutines.test.UnconfinedTestDispatcher
import net.ln4.ukai.core.Action
import net.ln4.ukai.core.Ask
import net.ln4.ukai.core.Attached
import net.ln4.ukai.core.ComposeAction
import net.ln4.ukai.core.Contact
import net.ln4.ukai.core.CoreInterface
import net.ln4.ukai.core.Draft
import net.ln4.ukai.core.Field
import net.ln4.ukai.core.Live
import net.ln4.ukai.core.Machine
import net.ln4.ukai.core.NewThreadAction
import net.ln4.ukai.core.Notice
import net.ln4.ukai.core.Place
import net.ln4.ukai.core.Project
import net.ln4.ukai.core.Thread
import net.ln4.ukai.core.ThreadAction
import net.ln4.ukai.core.ThreadLink
import net.ln4.ukai.core.ThreadPart
import net.ln4.ukai.core.ThreadState
import net.ln4.ukai.core.View
import net.ln4.ukai.core.Written
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNull
import org.junit.Test

private const val THREAD = "t"
private const val TITLE = "a title"
private const val THINKER = "the muse"

private class ScriptedCore : CoreInterface {
    val acts = mutableListOf<Action>()
    var wakes = 0

    override fun act(action: Action) {
        acts += action
    }

    override fun awake() {
        wakes += 1
    }

    override fun asleep() = Unit
    override suspend fun ask(method: String, params: String) = "null"
    override suspend fun attachment(thread: String, id: UInt) = "null"
    override fun ticketProblem(text: String, needsRelay: Boolean): String? = null
}

@OptIn(ExperimentalCoroutinesApi::class)
class ClientTest {
    private val core = ScriptedCore()
    private val dispatcher = UnconfinedTestDispatcher()
    private val client = Client(TestScope(dispatcher), dispatcher) { core }

    private fun show(vararg views: View) = client.show(views.asList())

    private fun thread(id: String, state: ThreadState) = Thread(id, "m", null, "", "", 1_000UL, state, true, false, 0UL)

    @Test
    fun a_phone_that_is_nobodys_knows_no_world() {
        assertNull(client.world)
        show(View.Contact(Contact.Connecting), View.Threads(listOf(thread(THREAD, ThreadState.Idle))))
        assertNull(client.world)
        show(View.Contact(Contact.Connected("m", true)))
        assertEquals(1, client.world?.threads?.size)
        show(View.Contact(Contact.Lost(0UL, "gone")))
        assertEquals(1, client.world?.threads?.size)
        show(View.Contact(Contact.Out(false, null)))
        assertNull(client.world)
    }

    @Test
    fun a_thread_that_was_left_hears_nothing_and_the_same_one_opened_again_does() {
        val left = client.open(THREAD)
        client.leave(left)
        val opened = client.open(THREAD)
        // Whoever has it on another screen says so late.
        client.leave(left)
        show(View.Thread(THREAD, ThreadPart.Title(TITLE)))
        assertEquals("", left.title)
        assertEquals(TITLE, opened.title)
        assertEquals(listOf(Action.Open(THREAD), Action.Leave(THREAD), Action.Open(THREAD)), core.acts)
    }

    @Test
    fun a_network_wakes_only_an_app_that_somebody_sees() {
        client.network(true)
        assertEquals(0, core.wakes)
        client.start()
        client.network(true)
        assertEquals(2, core.wakes)
        client.stop()
        client.network(true)
        assertEquals(2, core.wakes)
    }

    @Test
    fun a_new_thread_goes_on_screen() {
        var place: Place? = null
        client.go = { place = it }
        show(View.NewThread(EMPTY.copy(field = Field(1u, "fix it", 6u))))
        val form = client.form
        assertEquals("fix it", form?.writing?.value?.text)
        form?.act(NewThreadAction.Start)
        show(View.NewThread(null), View.Go(Place.Thread(THREAD)))
        assertNull(client.form)
        assertEquals(Place.Thread(THREAD), place)
    }

    @Test
    fun nothing_stays_of_a_core_that_ended() {
        val opened = client.open(THREAD)
        fun tell(vararg parts: ThreadPart) = show(*parts.map { View.Thread(THREAD, it) }.toTypedArray())
        fun live(text: String) = ThreadPart.Live(Live(false, text, "", null, null, emptyList(), null))
        val ask = Ask.Other("a", null, "look there")
        show(View.NewThread(EMPTY), View.Warning("update it"), View.Contact(Contact.Connected("m", true)))
        tell(ThreadPart.Link(ThreadLink.Ready), live("half an "), ThreadPart.Asks(listOf(ask)))
        tell(ThreadPart.Draft(Draft(Field(2u, "typed", 5u), emptyList(), emptyList(), false, false)))
        client.beginAnew()
        assertNull(client.form)
        assertEquals(emptyList<Ask>(), opened.asks)
        assertEquals(ThreadLink.Opening, opened.link)
        // The next core counts from the beginning too.
        tell(live("half an answer"), ThreadPart.Draft(Draft(Field(2u, "saved", 5u), emptyList(), emptyList(), false, false)))
        assertEquals("half an answer", opened.live.text)
        assertEquals("saved", opened.writing.value.text)
        assertNull(client.world?.warning)
    }

    @Test
    fun a_thought_has_the_name_of_its_thinker_once_it_comes() {
        val opened = client.open(THREAD)
        fun think(thinking: String, thinker: String?) =
            show(View.Thread(THREAD, ThreadPart.Live(Live(false, "", thinking, null, thinker, emptyList(), null))))
        think("**Looking**\nat it", null)
        assertEquals(ThoughtSoFar(null, "Looking\nat it"), opened.live.thought)
        think(" closely", THINKER)
        assertEquals(ThoughtSoFar(THINKER, "Looking\nat it closely"), opened.live.thought)
    }

    @Test
    fun an_open_picker_covers_the_thread_until_it_gives_back_what_was_picked() {
        val opened = client.open(THREAD)
        core.acts.clear()
        opened.cover(Cover.PICKER, isCovered = true)
        opened.cover(Cover.SHEET, isCovered = true)
        opened.cover(Cover.SHEET, isCovered = false)
        opened.cover(Cover.PICKER, isCovered = false)
        val told = core.acts.map { ((it as Action.Thread).act as ThreadAction.Cover).isCovered }
        assertEquals(listOf(true, false), told)
    }

    @Test
    fun a_field_takes_only_what_the_core_wrote_itself() {
        val written = mutableListOf<Written>()
        val writing = Writing { written += it }
        writing.take(Field(1u, "a", 1u))
        writing.type(TextFieldValue("ab", TextRange(2)))
        writing.take(Field(1u, "a", 1u))
        assertEquals("ab", writing.value.text)
        // The core counts whole characters, and Kotlin the halves of some.
        writing.take(Field(2u, "\uD83D\uDE80 go", 1u))
        assertEquals(TextRange(2), writing.value.selection)
        writing.type(writing.value.copy(selection = TextRange(3)))
        assertEquals(listOf(Written(1u, "ab", 2u), Written(2u, "\uD83D\uDE80 go", 2u)), written)
    }

    @Test
    fun only_pictures_that_the_core_took_are_read_and_only_once() {
        val opened = client.open(THREAD)
        core.acts.clear()
        val gone: suspend () -> String = { throw IllegalStateException("it is gone") }
        client.pictures.attach(THREAD, Chosen("a.png", "image/png", 3, { "aW1n" }))
        client.pictures.attach(THREAD, Chosen("b.svg", "image/svg+xml", 3, { error("nobody took it") }))
        client.pictures.attach(THREAD, Chosen("c.png", "image/png", 3, gone))
        val shown = listOf(Attached(1u, "a.png", false), Attached(3u, "c.png", false))
        val draft = Draft(Field(1u, "", 0u), emptyList(), shown, true, false)
        repeat(2) { show(View.Thread(THREAD, ThreadPart.Draft(draft))) }
        assertEquals(shown, opened.pictures)
        assertEquals(true, opened.isHeld)
        val told = core.acts.map { ((it as Action.Thread).act as ThreadAction.Compose).v1 }
        val expected = listOf(
            ComposeAction.Attach(1u, "a.png", "image/png", 3uL),
            ComposeAction.Attach(2u, "b.svg", "image/svg+xml", 3uL),
            ComposeAction.Attach(3u, "c.png", "image/png", 3uL),
            ComposeAction.Attached(1u, "aW1n"),
            ComposeAction.Unreadable(3u, "it is gone"),
        )
        assertEquals(expected, told)
    }

    @Test
    fun pictures_are_read_one_after_the_other() {
        client.open(THREAD)
        val files = List(2) { CompletableDeferred<String>() }
        val begun = mutableListOf<Int>()
        files.forEachIndexed { at, file ->
            val read: suspend () -> String = {
                begun += at
                file.await()
            }
            client.pictures.attach(THREAD, Chosen("$at.png", "image/png", 3, read))
        }
        val shown = listOf(Attached(1u, "0.png", false), Attached(2u, "1.png", false))
        show(View.Thread(THREAD, ThreadPart.Draft(Draft(Field(1u, "", 0u), emptyList(), shown, false, false))))
        assertEquals(listOf(0), begun)
        files[0].complete("aW1n")
        assertEquals(listOf(0, 1), begun)
    }

    @Test
    fun every_notice_is_seen_and_none_twice() {
        val first = Notice("a.png is too large", true, null, false)
        val second = Notice("build: done", false, THREAD, false)
        show(View.Notice(first), View.Notice(second), View.Notice(first))
        assertEquals(first, client.notice)
        client.hush(first)
        // The time of the first was over just when the user tapped it.
        client.hush(first)
        assertEquals(second, client.notice)
        client.hush(second)
        assertNull(client.notice)
    }

    @Test
    fun half_a_character_does_not_get_to_the_core() {
        val written = mutableListOf<Written>()
        Writing { written += it }.type(TextFieldValue("a\uD83D b", TextRange(4)))
        assertEquals(listOf(Written(0u, "a? b", 4u)), written)
    }

    @Test
    fun a_filter_goes_with_its_last_thread_and_can_be_taken_away_until_then() {
        val project = Project("p", "app", "m", "/", emptyList(), emptyList(), emptyList())
        val machine = Machine("m", "desk", true, false, true, false, null)
        val other = thread("other", ThreadState.Idle)
        val inProject = thread(THREAD, ThreadState.Idle).copy(project = project.id)
        val world = World(listOf(machine), listOf(project), listOf(inProject, other))
        val filter = Filter(world, project.id, null)
        assertEquals(listOf(true, true, false), listOf(filter.isOn, filter.takes(inProject), filter.takes(other)))
        val without = Filter(world.copy(threads = listOf(other)), project.id, null)
        assertEquals(listOf(false, true), listOf(without.isOn, without.takes(other)))
    }

    @Test
    fun a_thread_waits_since_it_asked_and_not_since_its_turn_began() {
        val begun = 1_000UL
        fun threads(vararg states: ThreadState) = states.mapIndexed { at, state -> thread("$at", state) }
        val asks = ThreadState.WaitsForPermission
        // Nobody knows how long the first has waited. The second begins while the phone looks on.
        val first = waitingSince(emptyMap(), threads(asks, ThreadState.Working), wasWatching = false, nowMs = 60_000)
        assertEquals(mapOf("0" to begun), first)
        val second = waitingSince(first, threads(asks, asks), wasWatching = true, nowMs = 70_000)
        assertEquals(mapOf("0" to begun, "1" to 70_000UL), second)
        val answered = waitingSince(second, threads(ThreadState.Working, asks), wasWatching = true, nowMs = 80_000)
        assertEquals(90_000UL, waitingSince(answered, threads(asks, asks), wasWatching = true, nowMs = 90_000)["0"])
    }
}
