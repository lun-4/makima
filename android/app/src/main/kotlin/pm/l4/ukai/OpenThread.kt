package pm.l4.ukai

import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.setValue
import net.ln4.ukai.core.Ask
import net.ln4.ukai.core.Item
import net.ln4.ukai.core.Live
import net.ln4.ukai.core.PermissionChoice
import net.ln4.ukai.core.Queued
import net.ln4.ukai.core.Sent
import net.ln4.ukai.core.ThreadLink
import net.ln4.ukai.core.ThreadListener
import net.ln4.ukai.core.ThreadStatus

data class Outgoing(val id: ULong, val text: String)

/** A thread that is followed. State is written on the main thread only. */
class OpenThread(val id: String, private val client: Client) : ThreadListener {
    var items by mutableStateOf(emptyList<Item>())
        private set
    var live by mutableStateOf(Live("", "", null))
        private set
    var asks by mutableStateOf(emptyList<Ask>())
        private set
    var status by mutableStateOf(ThreadStatus(false, emptyList(), null))
        private set
    var link by mutableStateOf<ThreadLink>(ThreadLink.Opening)
        private set

    /** What was sent, until the machine has it. */
    var outgoing by mutableStateOf(emptyList<Outgoing>())
        private set

    /** Asks that were answered here, and are still listed until the machine heard it. */
    var answered by mutableStateOf(emptySet<String>())
        private set

    /** What became of a message can be told before [send] knows its id. */
    private val early = mutableSetOf<ULong>()

    private val handle = client.core.openThread(id, this)

    val openAsks: List<Ask> get() = asks.filter { it.key !in answered }

    override fun items(from: UInt, items: List<Item>) = client.onMain { this.items = spliced(this.items, from.toInt(), items) }

    override fun live(live: Live) = client.onMain { this.live = live }

    override fun asks(asks: List<Ask>) = client.onMain {
        this.asks = asks
        answered = answered intersect asks.map { it.key }.toSet()
    }

    override fun status(status: ThreadStatus) = client.onMain { this.status = status }

    override fun link(link: ThreadLink) = client.onMain {
        // An answer that went into a broken link may be lost, so the ask is open again.
        if (link is ThreadLink.Lost) answered = emptySet()
        this.link = link
    }

    override fun sent(id: ULong, outcome: Sent) = client.onMain {
        if (outgoing.any { it.id == id }) outgoing = outgoing.filter { it.id != id } else early += id
        if (outcome is Sent.Returned) {
            client.drafts.giveBack(this.id, outcome.text)
            client.notice("Your message is back: ${outcome.reason}.", true, this.id)
        }
    }

    fun delete(waiting: Queued) = handle.deleteQueued(waiting.id)

    /** Takes a message that waits back into the field. */
    fun edit(waiting: Queued) = handle.editQueued(waiting.id, client.drafts[id].isNotBlank())

    override fun unqueued(text: String) = client.onMain { client.drafts.giveBack(id, text) }

    /** Sends the draft. */
    fun send() {
        val text = client.drafts[id].trim()
        if (text.isEmpty()) return
        client.drafts[id] = ""
        val sent = handle.send(text)
        if (!early.remove(sent)) outgoing = outgoing + Outgoing(sent, text)
    }

    fun answer(ask: Ask.Permission, choice: PermissionChoice) {
        answered = answered + ask.id
        handle.answerPermission(ask.id, choice)
    }

    fun answer(ask: Ask.Question, answers: List<List<String>>?) {
        answered = answered + ask.id
        handle.answerQuestion(ask.id, answers)
    }

    fun answer(ask: Ask.Other) {
        answered = answered + ask.id
        handle.answerOther(ask.id)
    }

    fun cancel() = handle.cancel()

    suspend fun body(call: String): String = handle.toolBody(call)

    fun close() = handle.leave()
}

val Ask.key: String
    get() = when (this) {
        is Ask.Permission -> id
        is Ask.Question -> id
        is Ask.Other -> id
    }

fun <T> spliced(before: List<T>, from: Int, news: List<T>): List<T> = before.take(from) + news
