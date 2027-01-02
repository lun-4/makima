package pm.l4.ukai

import net.ln4.ukai.core.Item
import net.ln4.ukai.core.Live
import net.ln4.ukai.core.ToolState

private const val FEWEST_FOLDED = 2
private const val THOUGHT_LINES = 3

/** The items from [first] on. The core has the ones before, and shows them when it is asked to. */
data class Conversation(val first: Int = 0, val items: List<Item> = emptyList()) {
    /** Of [total] items, [news] are those from [at] on. All others stay as they are. */
    fun with(total: Int, at: Int, news: List<Item>): Conversation {
        val isApart = at > first + items.size || at + news.size < first
        if (items.isEmpty() || isApart) return Conversation(at, news)
        val before = items.take((at - first).coerceAtLeast(0))
        val after = items.drop((at + news.size - first).coerceAtLeast(0))
        val begin = minOf(first, at)
        return Conversation(begin, (before + news + after).take((total - begin).coerceAtLeast(0)))
    }
}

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
fun rows(conversation: Conversation, foldNewest: Boolean): List<Row> {
    val (first, items) = conversation
    val newestTurn = if (foldNewest) items.size else items.indexOfLast { it is Item.User }
    val rows = mutableListOf<Row>()
    var at = 0
    while (at < items.size) {
        var end = at
        while (end < items.size && end < newestTurn && (items[end] is Item.Tool || items[end] is Item.Thinking)) end += 1
        val run = items.subList(at, end)
        if (run.count { it is Item.Tool } >= FEWEST_FOLDED) {
            rows += Row.Calls(first + at, run)
            at = end
        } else {
            val last = maxOf(end, at + 1)
            (at until last).mapTo(rows) { Row.Single(first + it, items[it]) }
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

/** A thought that is being written: who thinks it, once a plugin names them, over its last lines. */
data class ThoughtSoFar(val thinker: String?, val lines: String)

val Live.thought
    get() = ThoughtSoFar(
        thinker,
        thinking.trim().replace("**", "").lines().filter(String::isNotBlank).takeLast(THOUGHT_LINES).joinToString("\n"),
    )
