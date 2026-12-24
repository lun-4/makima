package pm.l4.ukai

import net.ln4.ukai.core.Item
import net.ln4.ukai.core.ToolState
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test

class TranscriptTest {
    private val user = Item.User("do it", 0u)
    private val agent = Item.Agent("done")
    private val thought = Item.Thinking("hm")
    private fun call(state: ToolState = ToolState.DONE) = Item.Tool("c", "bash", "ls", state, emptyList(), null)

    private fun keys(items: List<Item>, foldNewest: Boolean) = rows(items, foldNewest).map { it.key }

    @Test
    fun calls_of_an_earlier_turn_fold_while_those_of_the_newest_stay() {
        val items = listOf(user, call(), thought, call(), agent, user, call(), call())
        assertEquals(listOf("item 0", "calls 1", "item 4", "item 5", "item 6", "item 7"), keys(items, foldNewest = false))
        assertEquals(listOf("item 0", "calls 1", "item 4", "item 5", "calls 6"), keys(items, foldNewest = true))
    }

    @Test
    fun a_fold_counts_calls_and_failures_but_not_thoughts() {
        val fold = rows(listOf(user, call(), thought, call(ToolState.FAILED)), foldNewest = true).last() as Row.Calls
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
    fun news_replace_everything_from_their_index_on() {
        assertEquals(listOf(1, 2, 7, 8), spliced(listOf(1, 2, 3, 4, 5), 2, listOf(7, 8)))
        assertEquals(listOf(1), spliced(listOf(1, 2, 3), 1, emptyList()))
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
