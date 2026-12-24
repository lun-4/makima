package pm.l4.ukai

import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateMapOf
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.setValue
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.launch
import net.ln4.ukai.core.Contact
import net.ln4.ukai.core.CoreInterface
import net.ln4.ukai.core.CoreListener
import net.ln4.ukai.core.Ticket
import net.ln4.ukai.core.World

data class Notice(val text: String, val isError: Boolean, val thread: String?)

/** A phone that is one of the user's devices, or is to become one. State is written on the main thread only. */
class Client(private val scope: CoroutineScope, makeCore: (CoreListener) -> CoreInterface) : CoreListener {
    var contact by mutableStateOf<Contact>(Contact.Connecting)
        private set
    var world by mutableStateOf<World?>(null)
        private set
    var waitingSince by mutableStateOf(emptyMap<String, ULong>())
        private set
    var hasNetwork by mutableStateOf(true)
        private set
    var notice by mutableStateOf<Notice?>(null)
        private set
    val drafts = Drafts()

    /** Whether the world is as it was a moment ago, and not from before a connection was lost. */
    private var isWatching = false
    val core = makeCore(this)
    var isEnrolled by mutableStateOf(core.isEnrolled())
        private set

    override fun contact(contact: Contact) = onMain {
        this.contact = contact
        if (contact !is Contact.Connected) isWatching = false
    }

    override fun world(world: World) = onMain {
        waitingSince = waitingSince(waitingSince, world, isWatching, System.currentTimeMillis())
        isWatching = contact is Contact.Connected
        this.world = world
    }

    override fun notice(text: String, isError: Boolean, thread: String?) = onMain { notice = Notice(text, isError, thread) }

    fun network(isThere: Boolean) = onMain {
        hasNetwork = isThere
        if (isThere) core.networkChanged()
    }

    fun say(text: String) = notice(text, false, null)

    fun complain(text: String) = notice(text, true, null)

    fun hush() {
        notice = null
    }

    suspend fun enroll(ticket: Ticket, name: String) {
        core.enroll(ticket, name)
        isEnrolled = true
    }

    fun forget() {
        core.forget()
        drafts.clear()
        world = null
        contact = Contact.Connecting
        isEnrolled = false
    }

    fun start() {
        if (isEnrolled) core.start()
    }

    /** Runs what the user asked for, and shows why it did not work. */
    fun attempt(done: String? = null, work: suspend () -> Unit) {
        scope.launch {
            try {
                work()
                done?.let(::say)
            } catch (gone: CancellationException) {
                throw gone
            } catch (error: Exception) {
                complain(textOf(error))
            }
        }
    }

    fun onMain(work: () -> Unit) {
        scope.launch { work() }
    }
}

fun textOf(error: Throwable): String = error.message?.ifBlank { null } ?: error.javaClass.simpleName

/** What is written in each thread and not sent. It outlives the screen it was written on. */
class Drafts {
    private val texts = mutableStateMapOf<String, String>()

    operator fun get(thread: String): String = texts[thread].orEmpty()

    operator fun set(thread: String, text: String) {
        if (text.isEmpty()) texts.remove(thread) else texts[thread] = text
    }

    /** A message that was not taken goes before what was written since. */
    fun giveBack(thread: String, text: String) {
        this[thread] = listOf(text, this[thread]).filter(String::isNotBlank).joinToString("\n\n")
    }

    fun clear() = texts.clear()

    fun saved(): HashMap<String, String> = HashMap(texts)

    fun restore(saved: Map<String, String>) = texts.putAll(saved)
}
