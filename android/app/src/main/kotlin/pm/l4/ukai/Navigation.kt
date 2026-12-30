package pm.l4.ukai

import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.setValue
import androidx.lifecycle.SavedStateHandle
import androidx.lifecycle.ViewModel
import net.ln4.ukai.core.NewThreadAction
import net.ln4.ukai.core.Notice
import net.ln4.ukai.core.Place
import net.ln4.ukai.core.Thread

sealed interface Screen {
    data class InThread(val thread: OpenThread) : Screen

    data object Machines : Screen
}

/** What is over the list of threads. Threads are followed only while they are in sight, as each costs a connection. */
class Navigation(val client: Client, private val saved: SavedStateHandle) : ViewModel() {
    var screen by mutableStateOf<Screen?>(null)
        private set

    /** The thread whose question is answered over the list. */
    var answering by mutableStateOf<OpenThread?>(null)
        private set

    /** The thread to stop or delete. */
    var held by mutableStateOf<Thread?>(null)

    private val go: (Place) -> Unit = { place ->
        when (place) {
            is Place.Thread -> open(place.thread)
            is Place.NewThread -> client.write()
        }
    }

    init {
        client.go = go
        saved.get<String>(OPEN)?.let(::open)
    }

    /** The list of threads says already what became of a thread, unless a sheet is over it. A text
     * that is nowhere else is not in there. */
    fun showsItself(notice: Notice): Boolean =
        !notice.isError && !notice.isKept && notice.thread != null && screen == null && answering?.id != notice.thread

    fun open(id: String) {
        close()
        stopAnswering()
        stopWriting()
        screen = Screen.InThread(client.open(id))
        saved[OPEN] = id
    }

    fun machines() {
        close()
        screen = Screen.Machines
    }

    fun close() {
        (screen as? Screen.InThread)?.thread?.let(client::leave)
        screen = null
        saved[OPEN] = null
    }

    fun answer(id: String) {
        stopAnswering()
        answering = client.open(id)
    }

    fun stopAnswering() {
        answering?.let(client::leave)
        answering = null
    }

    fun stopWriting() {
        client.form?.act(NewThreadAction.Close)
    }

    fun forget() {
        close()
        stopAnswering()
        client.forget()
    }

    override fun onCleared() {
        // Another one may be there already.
        if (client.go === go) client.go = {}
        (screen as? Screen.InThread)?.thread?.let(client::leave)
        answering?.let(client::leave)
    }

    private companion object {
        const val OPEN = "open"
    }
}
