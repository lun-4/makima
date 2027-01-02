package pm.l4.ukai

import net.ln4.ukai.core.Item
import net.ln4.ukai.core.Live
import net.ln4.ukai.core.ToolState
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test

class TranscriptTest {
    private val user = Item.User("do it", 0u)
    private val agent = Item.Agent("done", null, 0u)
    private val thought = Item.Thinking("hm", null)
    private fun call(state: ToolState = ToolState.DONE) = Item.Tool("c", "bash", "ls", state, emptyList(), null, null, 0u, emptyList(), false)

    private fun keys(items: List<Item>, foldNewest: Boolean) = rows(Conversation(items = items), foldNewest).map { it.key }

    @Test
    fun calls_of_an_earlier_turn_fold_while_those_of_the_newest_stay() {
        val items = listOf(user, call(), thought, call(), agent, user, call(), call())
        assertEquals(listOf("item 0", "calls 1", "item 4", "item 5", "item 6", "item 7"), keys(items, foldNewest = false))
        assertEquals(listOf("item 0", "calls 1", "item 4", "item 5", "calls 6"), keys(items, foldNewest = true))
    }

    @Test
    fun a_fold_counts_calls_and_failures_but_not_thoughts() {
        val fold = rows(Conversation(items = listOf(user, call(), thought, call(ToolState.FAILED))), foldNewest = true).last() as Row.Calls
        assertEquals(2, fold.calls)
        assertEquals(1, fold.failed)
    }

    @Test
    fun a_single_call_stays_as_it_is() {
        assertEquals(listOf("item 0", "item 1", "item 2", "item 3"), keys(listOf(user, thought, call(), agent), foldNewest = true))
    }

    @Test
    fun keys_stay_while_the_transcript_grows() {
        val items = listOf(user, call(), call(), agent)
        val before = keys(items, foldNewest = true)
        assertEquals(before, keys(items + listOf(user, call(), agent), foldNewest = false).take(before.size))
    }

    @Test
    fun keys_stay_when_earlier_items_come() {
        val newest = Conversation(first = 2, items = listOf(user, agent))
        val keys = rows(newest, foldNewest = true).map { it.key }
        val whole = newest.with(total = 4, at = 0, news = listOf(user, agent))
        assertEquals(Conversation(0, listOf(user, agent, user, agent)), whole)
        assertEquals(keys, rows(whole, foldNewest = true).map { it.key }.takeLast(2))
    }

    @Test
    fun news_change_what_they_name_and_nothing_else() {
        val notes = (0..4).map { Item.Note("$it", false) }
        val new = Item.Note("new", false)
        val shown = Conversation(first = 5, items = notes)
        fun with(total: Int, at: Int, vararg news: Item) = shown.with(total, at, news.asList())
        assertEquals(Conversation(5, notes + new), with(11, 10, new))
        assertEquals(Conversation(5, notes.take(1) + new + notes.drop(2)), with(10, 6, new))
        assertEquals(Conversation(5, notes.take(2) + new), with(8, 7, new))
        assertEquals(Conversation(5, notes.take(2)), with(7, 7))
        assertEquals(Conversation(0, emptyList()), with(0, 0))
    }

    @Test
    fun live_text_grows_until_it_is_void() {
        fun live(isAnew: Boolean, text: String) = Live(isAnew, text, "", null, null, emptyList(), null)
        assertEquals("one two", live(false, "one ").with(live(false, "two")).text)
        assertEquals("two", live(false, "one ").with(live(true, "two")).text)
    }

    @Test
    fun growing_text_does_not_end_the_following() {
        // The end moves away before the list has moved after it.
        assertTrue(Follow().scrolled(byUser = false, atEnd = false).isFollowing)
    }

    @Test
    fun a_reader_who_scrolled_up_is_told_of_news_until_the_end_is_reached() {
        val reading = Follow().scrolled(byUser = true, atEnd = false)
        assertFalse(reading.isFollowing)
        assertFalse(reading.hasNews)
        val told = reading.grew()
        assertTrue(told.hasNews)
        assertEquals(Follow(), told.scrolled(byUser = true, atEnd = true))
    }

    @Test
    fun an_end_that_comes_nearer_by_itself_does_not_take_the_reader_along() {
        val reading = Follow().scrolled(byUser = true, atEnd = false)
        assertEquals(reading, reading.scrolled(byUser = false, atEnd = true))
    }
}
