package pm.l4.ukai

import android.content.ContentResolver
import android.net.Uri
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateListOf
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.setValue
import java.security.SecureRandom
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.launch
import net.ln4.ukai.core.Action
import net.ln4.ukai.core.Contact
import net.ln4.ukai.core.CoreInterface
import net.ln4.ukai.core.Listener
import net.ln4.ukai.core.Machine
import net.ln4.ukai.core.NewThreadAction
import net.ln4.ukai.core.Notice
import net.ln4.ukai.core.Place
import net.ln4.ukai.core.Project
import net.ln4.ukai.core.Thread
import net.ln4.ukai.core.View
import org.json.JSONObject

private const val KEY_BYTES = 32

/** As `ukai_protocol::Request` has them. */
private const val STOP = "_ukai/threads/stop"
private const val DELETE = "_ukai/threads/delete"

data class World(
    val machines: List<Machine> = emptyList(),
    val projects: List<Project> = emptyList(),
    /** The newest first. */
    val threads: List<Thread> = emptyList(),
    val warning: String? = null,
)

/** What the core shows, as state for the screens. It is written on the main thread only. */
class Client(
    private val scope: CoroutineScope,
    worker: CoroutineDispatcher = Dispatchers.Default,
    makeCore: (Listener) -> CoreInterface,
) : Listener {
    /** Absent until the core runs. */
    var contact by mutableStateOf<Contact?>(null)
        private set

    /** Absent until all of it is there. */
    var world by mutableStateOf<World?>(null)
        private set
    var waitingSince by mutableStateOf(emptyMap<String, ULong>())
        private set
    var hasNetwork by mutableStateOf(true)
        private set
    private val notices = mutableStateListOf<Notice>()

    /** The oldest that was not hushed. The others wait behind it. */
    val notice: Notice? get() = notices.firstOrNull()
    var form by mutableStateOf<NewThreadForm?>(null)
        private set

    /** Shows what the core wants on screen. */
    var go: (Place) -> Unit = {}
    private var known = World()

    /** Whether the threads are as they were a moment ago, and not from before a connection was lost. */
    private var isWatching = false
    private var isInFront = false
    private val open = mutableMapOf<String, OpenThread>()
    val core = makeCore(this)
    val pictures = Pictures(core, scope, worker)

    override fun show(views: List<View>) = onMain {
        val threads = known.threads
        views.forEach(::take)
        val isOut = contact == null || contact is Contact.Out || contact is Contact.Enrolling
        val isConnected = contact is Contact.Connected
        world = if (!isOut && (world != null || isConnected)) known else null
        if (known.threads !== threads) {
            waitingSince = waitingSince(waitingSince, known.threads, isWatching, System.currentTimeMillis())
        }
        isWatching = isConnected
    }

    override fun beginAnew() = onMain {
        form = null
        known = known.copy(warning = null)
        open.values.forEach(OpenThread::beginAnew)
    }

    private fun take(view: View) {
        when (view) {
            is View.Contact -> contact = view.v1
            is View.Machines -> known = known.copy(machines = view.v1)
            is View.Projects -> known = known.copy(projects = view.v1)
            is View.Threads -> known = known.copy(threads = view.v1)
            is View.Warning -> known = known.copy(warning = view.v1)
            is View.NewThread -> form = view.v1?.let { shown -> (form ?: NewThreadForm(core)).also { it.take(shown) } }
            is View.Thread -> open[view.thread]?.take(view.part)
            is View.Notice -> tell(view.v1)
            is View.Go -> go(view.v1)
            is View.Name, is View.Revocation -> Unit
        }
    }

    fun start() {
        isInFront = true
        core.awake()
    }

    fun stop() {
        isInFront = false
        core.asleep()
    }

    fun network(isThere: Boolean) = onMain {
        hasNetwork = isThere
        if (isThere && isInFront) core.awake()
    }

    fun hush(notice: Notice) {
        notices -= notice
    }

    /** What waits already is not said twice. */
    private fun tell(notice: Notice) {
        if (notice !in notices) notices += notice
    }

    /** [code] is any text with a code in it. [contact] tells what comes of it. */
    fun enroll(code: String, name: String) {
        val key = ByteArray(KEY_BYTES).also(SecureRandom()::nextBytes)
        core.act(Action.Enroll(code, name, key))
    }

    fun forget() = core.act(Action.Forget)

    fun write() = core.act(Action.NewThread(NewThreadAction.Open(null)))

    fun open(id: String): OpenThread {
        core.act(Action.Open(id))
        return OpenThread(id, core, pictures).also { open[id] = it }
    }

    fun leave(thread: OpenThread) {
        if (open.remove(thread.id, thread)) core.act(Action.Leave(thread.id))
    }

    fun attach(thread: OpenThread, files: ContentResolver, chosen: List<Uri>) {
        scope.launch { chosen.forEach { trying { pictures.attach(thread.id, files.chosen(it)) } } }
    }

    fun stop(thread: Thread) = ask(STOP, thread, "Stopped")

    fun delete(thread: Thread) = ask(DELETE, thread, "Deleted")

    private fun ask(method: String, thread: Thread, done: String) {
        val params = JSONObject().put("machine", thread.machine).put("thread", thread.id).toString()
        scope.launch {
            trying {
                core.ask(method, params)
                tell(Notice(done, false, null, false))
            }
        }
    }

    private suspend fun trying(work: suspend () -> Unit) = try {
        work()
    } catch (gone: CancellationException) {
        throw gone
    } catch (error: Exception) {
        tell(Notice(textOf(error), true, null, false))
    }

    private fun onMain(work: () -> Unit) {
        scope.launch { work() }
    }
}

fun textOf(error: Throwable): String = error.message?.ifBlank { null } ?: error.javaClass.simpleName
