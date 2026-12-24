package pm.l4.ukai

import net.ln4.ukai.core.Item
import net.ln4.ukai.core.ToolState

private const val FEWEST_FOLDED = 2

/** A line of the transcript. The key stays the same while the transcript grows. */
sealed interface Row {
    val key: String

    data class Single(val index: Int, val item: Item) : Row {
        override val key get() = "item $index"
    }

    /** Calls in a row, with what the agent thought between them. */
    data class Calls(val index: Int, val items: List<Item>) : Row {
        override val key get() = "calls $index"
        val calls = items.count { it is Item.Tool }
        val failed = items.count { it is Item.Tool && it.state == ToolState.FAILED }
    }
}

/**
 * Folds calls that follow each other, except those of the newest turn unless [foldNewest]: they are what
 * the user watches.
 */
fun rows(items: List<Item>, foldNewest: Boolean): List<Row> {
    val newestTurn = if (foldNewest) items.size else items.indexOfLast { it is Item.User }
    val rows = mutableListOf<Row>()
    var at = 0
    while (at < items.size) {
        var end = at
        while (end < items.size && end < newestTurn && (items[end] is Item.Tool || items[end] is Item.Thinking)) end += 1
        val run = items.subList(at, end)
        if (run.count { it is Item.Tool } >= FEWEST_FOLDED) {
            rows += Row.Calls(at, run)
            at = end
        } else {
            val last = maxOf(end, at + 1)
            (at until last).mapTo(rows) { Row.Single(it, items[it]) }
            at = last
        }
    }
    return rows
}

/**
 * Whether the transcript follows what is new. Only the user's own scrolling ends that, and coming back to
 * the end begins it again.
 */
data class Follow(val isFollowing: Boolean = true, val hasNews: Boolean = false) {
    fun scrolled(byUser: Boolean, atEnd: Boolean): Follow = when {
        // The end can also come nearer by itself, when live text goes before it is there for good.
        !byUser -> this
        atEnd -> Follow()
        else -> copy(isFollowing = false)
    }

    fun grew(): Follow = if (isFollowing) this else copy(hasNews = true)
}
